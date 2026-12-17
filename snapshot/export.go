package snapshot

import (
	"context"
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

var ErrExportIncomplete = errors.New("export incomplete")

// Export exports what it can below pathname and returns ErrExportIncomplete
// if anything was left out.
func (snap *Snapshot) Export(exp exporter.Exporter, pathname string, opts *ExportOptions) error {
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

	// these are wrong and need to be actually computed from the
	// entry that we're about to walk.  keeping for now for
	// simplicity.
	fileCount := snap.Header.GetSource(0).Summary.Directory.Files + snap.Header.GetSource(0).Summary.Below.Files
	dirCount := snap.Header.GetSource(0).Summary.Directory.Directories + snap.Header.GetSource(0).Summary.Below.Directories - uint64(len(strings.Split(pathname, "/"))-2)
	symlinkCount := snap.Header.GetSource(0).Summary.Directory.Symlinks + snap.Header.GetSource(0).Summary.Below.Symlinks
	totalSize := snap.Header.GetSource(0).Summary.Directory.Size + snap.Header.GetSource(0).Summary.Below.Size

	emitter.FilesystemSummary(fileCount, dirCount, symlinkCount, 0, totalSize)

	pvfs, err := snap.Filesystem()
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

	records := make(chan *connectors.Record, snap.AppContext().MaxConcurrency*2)
	results := make(chan *connectors.Result, snap.AppContext().MaxConcurrency*2)

	ctx, cancel := context.WithCancel(snap.AppContext())
	defer cancel()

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
			return pvfs.WalkDirpack(ctx, pathname, walkOpts, fn)
		}

		walkErr = walkdirFn(func(entrypath string, e *vfs.Entry, err error) error {
			if i%1000 == 0 {
				if err := ctx.Err(); err != nil {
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
						rd = newCountingReadCloser(rd, snap.repository.ExportStats.GetWriteSpan())
					}

					if throttler != nil {
						rd = throttler.WriteFromReadCloser(ctx, rd)
					}
					return rd, nil
				})
			return nil
		})

		if (exp.Flags() & location.FLAG_EXPORTXATTR) != 0 {
			_, _, xattrtree := pvfs.BTrees()
			xattriter, err := xattrtree.ScanFrom(pathname)
			if err != nil {
				pathError(pathname, fmt.Errorf("scan xattrs: %w", err))
				return
			}
			i := 0
			for xattriter.Next() {
				if i%1024 == 0 {
					if err := ctx.Err(); err != nil {
						if walkErr == nil {
							walkErr = err
						}
						break
					}
				}
				i++

				key, xattrmac := xattriter.Current()
				if !strings.HasPrefix(key, pathname) {
					continue
				}
				xattr, err := pvfs.ResolveXattr(xattrmac)
				if err != nil {
					pathError(pathname, fmt.Errorf("resolve xattr %q: %w", key, err))
					continue
				}
				xattrpath := path.Clean("/" + xattr.Path)
				if xattrpath != pathname && !pathIsWithin(xattrpath, pathname) {
					continue
				}
				xattrpath = strings.TrimPrefix(xattrpath, tostrip)
				if !strings.HasPrefix(xattrpath, "/") {
					xattrpath = "/" + xattrpath
				}
				records <- connectors.NewXattr(xattrpath, xattr.Name, xattr.Type,
					func() (io.ReadCloser, error) {
						return io.NopCloser(vfs.NewObjectReader(snap.repository, xattr.ResolvedObject, xattr.Size, -1)), nil
					})
			}
			if err := xattriter.Err(); err != nil {
				pathError(pathname, fmt.Errorf("scan xattrs: %w", err))
			}
		}
	}()

	var (
		sctx = snap.Header.GetSource(0).Context
		meta = make(map[string]string, len(sctx))
	)
	for i := range sctx {
		meta[sctx[i].Key] = sctx[i].Value
	}

	err = exp.Export(ctx, meta, records, results)
	if err != nil {
		cancel()
	}

	wg.Wait() // wait the events reporting before exiting.

	// the walk sets walkErr before closing records: read it after the drain.
	for range records {
		failed.Add(1)
	}

	if err != nil {
		return err
	}

	if walkErr != nil {
		return fmt.Errorf("%w: %w", ErrExportIncomplete, walkErr)
	}
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("%w: %d errors", ErrExportIncomplete, n)
	}
	return nil
}
