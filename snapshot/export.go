package snapshot

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/exporter"
	"github.com/PlakarKorp/kloset/events"
	"github.com/PlakarKorp/kloset/iostat"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"github.com/PlakarKorp/kloset/throttle"
)

// countingReadCloser accounts the bytes the exporter reads against a write
// span, so throughput reflects what is actually exported.
type countingReadCloser struct {
	rd   io.ReadCloser
	span *iostat.Span
}

func newCountingReadCloser(rd io.ReadCloser, span *iostat.Span) *countingReadCloser {
	return &countingReadCloser{rd: rd, span: span}
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rd.Read(p)
	if n > 0 {
		c.span.Add(int64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rd.Close()
}

// symlinkAncestor returns the closest ancestor of entrypath present in
// symlinks. Keys and entrypath must be clean absolute paths.
func symlinkAncestor(symlinks map[string]struct{}, entrypath string) (string, bool) {
	if len(symlinks) == 0 {
		return "", false
	}
	for parent := path.Dir(entrypath); parent != "/" && parent != "."; parent = path.Dir(parent) {
		if _, ok := symlinks[parent]; ok {
			return parent, true
		}
	}
	return "", false
}

type ExportOptions struct {
	Strip           string
	ForceCompletion bool
	MaxWriteRate    int64
}

type SourceExportTarget struct {
	SourceIndex int
	Exporter    exporter.Exporter
	Pathname    string
}

var ErrExportIncomplete = errors.New("export incomplete")

// Export exports what it can below pathname and returns ErrExportIncomplete
// if anything was left out.
func (snap *Snapshot) Export(exp exporter.Exporter, pathname string, opts *ExportOptions) error {
	var targets []SourceExportTarget
	for i := range snap.sourceViews {
		targets = append(targets, SourceExportTarget{
			SourceIndex: i,
			Exporter:    exp,
			Pathname:    pathname,
		})
	}
	return snap.ExportTargets(targets, opts)
}

func (snap *Snapshot) ExportTargets(targets []SourceExportTarget, opts *ExportOptions) error {
	emitter := snap.Emitter("export")
	defer emitter.Close()

	snap.repository.ExportStats = iostat.New()
	sampler := iostat.NewSampler(emitter, snap.AppContext().IOStatsInterval,
		iostat.ScopedTracker{Name: "destination", T: snap.repository.ExportStats},
		iostat.ScopedTracker{Name: "storage", T: snap.repository.IOStats()},
	)
	sampler.Start(snap.AppContext())
	defer sampler.Stop()

	var throttler *throttle.Throttler
	if opts.MaxWriteRate > 0 {
		throttler = throttle.NewThrottler(0, opts.MaxWriteRate)
	}

	var fileCount, dirCount, symlinkCount, totalSize uint64
	for _, target := range targets {
		if target.SourceIndex < 0 || target.SourceIndex >= len(snap.sourceViews) {
			return fmt.Errorf("snapshot has no source at index %d", target.SourceIndex)
		}
		sv := snap.sourceViews[target.SourceIndex]
		svfs, err := sv.Filesystem()
		if err != nil {
			return err
		}
		vfsEntry, err := svfs.GetEntry(target.Pathname)
		if errors.Is(err, iofs.ErrNotExist) {
			return fmt.Errorf("%s is missing in source %d in snapshot %s: %w", target.Pathname, target.SourceIndex, hex.EncodeToString(snap.Header.GetIndexShortID()), os.ErrNotExist)
		} else if err != nil {
			return err
		}
		if !vfsEntry.IsDir() {
			fileCount++
			dirCount++ // account for the "/" directory holding the file to export
			totalSize += uint64(vfsEntry.Size())
			continue
		}
		summary, err := sv.SummaryFor(vfsEntry)
		if err != nil {
			return err
		}
		fileCount += summary.Directory.Files + summary.Below.Files
		dirCount += summary.Directory.Directories + summary.Below.Directories + 1
		symlinkCount += summary.Directory.Symlinks + summary.Below.Symlinks
		totalSize += summary.Directory.Size + summary.Below.Size
	}

	emitter.FilesystemSummary(fileCount, dirCount, symlinkCount, 0, totalSize)

	var incompleteErrors error
	for _, target := range targets {
		sv := snap.sourceViews[target.SourceIndex]
		err := sv.export(target.Exporter, target.Pathname, emitter, throttler)
		if errors.Is(err, ErrExportIncomplete) {
			incompleteErrors = errors.Join(incompleteErrors, fmt.Errorf("source %d: %w", target.SourceIndex, err))
		} else if err != nil {
			return err
		}
	}
	return incompleteErrors
}

func (sv *SourceView) export(exp exporter.Exporter, pathname string, emitter *events.Emitter, throttler *throttle.Throttler) error {
	pvfs, err := sv.Filesystem()
	if err != nil {
		return err
	}

	entry, err := pvfs.GetEntry(pathname)
	if err != nil {
		return err
	}
	pathname = entry.Path()

	tostrip := pathname
	if !entry.IsDir() {
		tostrip = path.Dir(tostrip)
		if tostrip == "/" {
			tostrip = ""
		}
	}

	records := make(chan *connectors.Record, sv.snapshot.AppContext().MaxConcurrency*2)
	results := make(chan *connectors.Result, sv.snapshot.AppContext().MaxConcurrency*2)

	var (
		walkErr error
		failed  atomic.Uint64
	)
	pathError := func(pathname string, err error) {
		failed.Add(1)
		emitter.PathError(pathname, err)
	}

	// if there are pending items in the results channel when the
	// Exporter exits, there's a chance we close the emitter while
	// this is still running.  wait for it.
	var wg sync.WaitGroup
	wg.Go(func() {
		for ack := range results {
			if ack.Err != nil {
				pathError(ack.Record.Pathname, ack.Err)
				if ack.Record.FileInfo.IsDir() {
					emitter.DirectoryError(ack.Record.Pathname, ack.Err)
				} else if ack.Record.FileInfo.Mode()&os.ModeSymlink != 0 {
					emitter.SymlinkError(ack.Record.Pathname, ack.Err)
				} else {
					emitter.FileError(ack.Record.Pathname, ack.Err)
				}
			} else if !ack.Record.IsXattr {
				emitter.PathOk(ack.Record.Pathname)
				if ack.Record.FileInfo.IsDir() {
					emitter.DirectoryOk(ack.Record.Pathname, ack.Record.FileInfo)
				} else if ack.Record.FileInfo.Mode()&os.ModeSymlink != 0 {
					emitter.SymlinkOk(ack.Record.Pathname)
				} else {
					emitter.FileOk(ack.Record.Pathname, ack.Record.FileInfo)
				}
			}
		}
	})

	go func() {
		defer close(records)

		// We are a single file, let's emit the root dir to create the parent
		// dir if any.
		if !entry.IsDir() {
			records <- connectors.NewRecord("/", "", objects.FileInfo{Lname: "/", Lmode: 0700 | os.ModeDir, LmodTime: time.Now()}, nil,
				func() (io.ReadCloser, error) {
					return nil, nil
				})
		}

		// emitted symlinks, to skip entries below them: an exporter can't tell
		// from the record stream that a path component is a symlink. WalkDir
		// yields parents before children, so a symlink is seen first.
		symlinks := make(map[string]struct{})

		i := 0

		walkdirFn := func(fn vfs.WalkDirFunc) error {
			if (exp.Flags() & location.FLAG_WALKDIRORDER) != 0 {
				return pvfs.WalkDir(pathname, fn)
			}

			walkOpts := &vfs.WalkDirpackOpts{ResolveObjects: true}
			return pvfs.WalkDirpack(sv.snapshot.AppContext(), pathname, walkOpts, fn)
		}

		walkErr = walkdirFn(func(entrypath string, e *vfs.Entry, err error) error {
			if i%1000 == 0 {
				if err := sv.snapshot.AppContext().Err(); err != nil {
					return err
				}
			}
			i++

			// a rejected entry arrives as (nil, err); skip it before deref.
			if err != nil {
				pathError(entrypath, err)
				return nil
			}

			// path.Clean will not remove ".." elements if the path is not
			// absolute.  so, let's make it absolute, clean it for good
			// hygiene, then strip prefix and make sure it's still absolute.
			if !strings.HasPrefix(entrypath, "/") {
				entrypath = "/" + entrypath
			}

			entrypath = path.Clean(entrypath)

			// simulate a chroot: strip the parent path from the entry path
			entrypath = strings.TrimPrefix(entrypath, tostrip)
			if !strings.HasPrefix(entrypath, "/") {
				entrypath = "/" + entrypath
			}

			emitter.Path(entrypath)

			if !path.IsAbs(entrypath) {
				pathError(entrypath, fmt.Errorf("snapshot entry has non-absolute path %q", entrypath))
				return fmt.Errorf("snapshot entry has non-absolute path %q", entrypath)
			}

			if parent, ok := symlinkAncestor(symlinks, entrypath); ok {
				err := fmt.Errorf("snapshot entry %q lies below symlink %q", entrypath, parent)
				pathError(entrypath, err)
				if e.FileInfo.IsDir() {
					return iofs.SkipDir // skip the whole subtree
				}
				return nil
			}

			isRegular := false
			if e.FileInfo.IsDir() {
				emitter.Directory(entrypath)
			} else if e.FileInfo.Mode()&os.ModeSymlink != 0 {
				symlinks[entrypath] = struct{}{}
				emitter.Symlink(entrypath)
			} else if e.FileInfo.Mode().IsRegular() {
				isRegular = true
				emitter.File(entrypath)
			}
			records <- connectors.NewRecord(entrypath, e.SymlinkTarget, e.FileInfo, e.ExtendedAttributes,
				func() (io.ReadCloser, error) {
					f, err := e.Open(pvfs)
					if err != nil {
						return nil, err
					}
					var rd io.ReadCloser = f
					if isRegular {
						rd = newCountingReadCloser(rd, sv.snapshot.repository.ExportStats.GetWriteSpan())
					}

					if throttler != nil {
						rd = throttler.WriteFromReadCloser(sv.snapshot.AppContext(), rd)
					}
					return rd, nil
				})
			return nil
		})

		if (exp.Flags() & location.FLAG_EXPORTXATTR) != 0 {
			_, _, xattrtree := pvfs.BTrees()
			xattriter, err := xattrtree.ScanFrom(pathname)
			if err != nil {
				/*
				 * Fail silently, for now. We do not have a good
				 * way of returning errors from here.
				 */
				return
			}
			i := 0
			for xattriter.Next() {
				if i%1024 == 0 {
					if err := sv.snapshot.AppContext().Err(); err != nil {
						break
					}
				}
				i++

				_, xattrmac := xattriter.Current()
				xattr, err := pvfs.ResolveXattr(xattrmac)
				if err != nil {
					break
				}
				records <- connectors.NewXattr(xattr.Path, xattr.Name, xattr.Type,
					func() (io.ReadCloser, error) {
						return io.NopCloser(vfs.NewObjectReader(sv.snapshot.repository, xattr.ResolvedObject, xattr.Size, -1)), nil
					})
			}
		}
	}()

	var (
		sctx = sv.snapshot.Header.GetSource(sv.Index()).Context
		meta = make(map[string]string, len(sctx))
	)
	for i := range sctx {
		meta[sctx[i].Key] = sctx[i].Value
	}

	err = exp.Export(sv.snapshot.AppContext(), meta, records, results)

	wg.Wait() // wait the events reporting before exiting.

	if err != nil {
		return err
	}

	// the walk sets walkErr before closing records: read it after the drain.
	for range records {
		failed.Add(1)
	}
	if walkErr != nil {
		return fmt.Errorf("%w: %w", ErrExportIncomplete, walkErr)
	}
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("%w: %d errors", ErrExportIncomplete, n)
	}
	return nil
}
