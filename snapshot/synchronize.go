package snapshot

import (
	"context"
	"fmt"
	"io"
	"slices"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/iostat"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"github.com/google/uuid"
)

// dummy importer
type syncImporter struct {
	root   string
	origin string
	typ    string
	fs     *vfs.Filesystem
	src    *Snapshot
}

func (p *syncImporter) Origin() string        { return p.origin }
func (p *syncImporter) Type() string          { return p.typ }
func (p *syncImporter) Root() string          { return p.root }
func (p *syncImporter) Flags() location.Flags { return 0 }

func (p *syncImporter) Ping(ctx context.Context) error {
	return nil
}

func (p *syncImporter) Close(ctx context.Context) error {
	return nil
}

func (p *syncImporter) Import(ctx context.Context, records chan<- *connectors.Record, results <-chan *connectors.Result) (map[string]string, error) {
	defer close(records)

	_, _, xattrtree := p.fs.BTrees()
	xattriter, err := xattrtree.ScanFrom("/")
	if err != nil {
		return nil, err
	}

	i := 0
	for erritem, err := range p.fs.Errors("/") {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		i++
		if err != nil {
			return nil, err
		}
		records <- connectors.NewError(erritem.Name, fmt.Errorf("%s", erritem.Error))
	}

	i = 0
	for xattriter.Next() {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		i++

		_, xattrmac := xattriter.Current()
		xattr, err := p.fs.ResolveXattr(xattrmac)
		if err != nil {
			return nil, err
		}
		records <- connectors.NewXattr(xattr.Path, xattr.Name, objects.AttributeExtended,
			func() (io.ReadCloser, error) {
				return io.NopCloser(vfs.NewObjectReader(p.src.repository, xattr.ResolvedObject, xattr.Size, -1)), nil
			})
	}
	if err := xattriter.Err(); err != nil {
		return nil, err
	}

	i = 0
	err = p.fs.WalkDirpack(ctx, "/", &vfs.WalkDirpackOpts{
		ResolveObjects: true,
	}, func(path string, entry *vfs.Entry, err error) error {
		if err != nil {
			return err
		}

		if i%1024 == 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		i++

		records <- connectors.NewRecord(path, entry.SymlinkTarget, entry.FileInfo, entry.ExtendedAttributes,
			func() (io.ReadCloser, error) {
				return entry.Open(p.fs)
			})
		return nil
	})

	return nil, err
}

func (src *Snapshot) Synchronize(dst *Builder) error {
	if src.Header.Identity.Identifier != uuid.Nil {
		data, err := src.repository.GetBlobBytes(resources.RT_SIGNATURE, src.Header.Identifier)
		if err != nil {
			return err
		}

		newmac := dst.repository.ComputeMAC(data)
		dst.Header.Identifier = newmac
		if dst.repository.BlobExists(resources.RT_SIGNATURE, newmac) {
			err = dst.repository.PutBlob(resources.RT_SIGNATURE, newmac, data, true)
			if err != nil {
				return err
			}
		}
	}

	fs, err := src.Filesystem()
	if err != nil {
		return err
	}

	// Do not do the "is store part of the import" detection, we are in a sync,
	// not in a backup.
	dst.noSkipSelf = true
	imp := &syncImporter{
		root: src.Header.GetSource(0).Importer.Directory,
		typ:  src.Header.GetSource(0).Importer.Type,
		//origin: fmt.Sprintf("%s-%s-%x", uuid.NewString(), src.repository.Configuration().RepositoryID, src.Header.Identifier),
		origin: src.Header.GetSource(0).Importer.Origin,
		fs:     fs,
		src:    src,
	}

	// copy rather than alias the source header: the builder appends its own
	// source to it, which must not leak into src
	hdr := *src.Header
	hdr.DataClasses = slices.Clone(src.Header.DataClasses)
	hdr.Classifications = slices.Clone(src.Header.Classifications)
	hdr.Tags = slices.Clone(src.Header.Tags)
	hdr.Context = slices.Clone(src.Header.Context)
	hdr.Sources = nil
	dst.Header = &hdr

	source, err := NewSource(dst.AppContext(), imp)
	if err != nil {
		return err
	}

	// Import labels its events "backup"; relabel to "synchronize".
	syncEmitter := dst.Emitter("synchronize")
	dst.emitter = syncEmitter
	defer syncEmitter.Close()

	// the total is known up front, so publish it like backup/export do.
	var fileCount, dirCount, symlinkCount, totalSize uint64
	for _, sv := range src.sourceViews {
		summary := sv.Summary()
		fileCount += summary.Directory.Files + summary.Below.Files
		dirCount += summary.Directory.Directories + summary.Below.Directories
		symlinkCount += summary.Directory.Symlinks + summary.Below.Symlinks
		totalSize += summary.Directory.Size + summary.Below.Size
	}
	dst.emitter.FilesystemSummary(
		fileCount,
		dirCount,
		symlinkCount,
		0,
		totalSize,
	)

	// dst.Import samples the destination side; the source repository's reads
	// live on a separate tracker, so sample those here to cover both stores.
	// Reset both per snapshot so they stay in step across snapshots.
	src.repository.IOStats().Reset()
	dst.repository.IOStats().Reset()
	srcSampler := iostat.NewSampler(syncEmitter, dst.AppContext().IOStatsInterval,
		iostat.ScopedTracker{Name: "source-storage", T: src.repository.IOStats()},
	)
	srcSampler.Start(dst.AppContext())

	if err := dst.Import(source); err != nil {
		srcSampler.Stop()
		return err
	}
	srcSampler.Stop()

	if len(imp.src.Header.Sources) != len(dst.Header.Sources) {
		return fmt.Errorf("synchronization failed: source count mismatch")
	}

	var srcErrors, dstErrors uint64
	for i := 0; i < len(imp.src.sourceViews); i++ {
		srcSummary := imp.src.Header.GetSource(i).Summary
		dstSummary := dst.Header.GetSource(i).Summary
		srcErrors += srcSummary.Directory.Errors + srcSummary.Below.Errors
		dstErrors += dstSummary.Directory.Errors + dstSummary.Below.Errors
	}

	if dstErrors != srcErrors {
		dst.repository.PackerManager.Wait()
		return fmt.Errorf("synchronization failed: source errors %d, destination errors %d", srcErrors, dstErrors)
	}

	if n := dst.failedRecords.Load(); n > 0 {
		dst.repository.PackerManager.Wait()
		return fmt.Errorf("synchronization failed: %d records not copied", n)
	}

	if !dst.builderOptions.NoCommit {
		return dst.Commit()
	} else {
		_, err := dst.PutSnapshot()
		return err
	}
}
