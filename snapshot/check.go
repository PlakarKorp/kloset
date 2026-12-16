package snapshot

import (
	"bytes"
	"errors"
	"fmt"
	"hash"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PlakarKorp/kloset/events"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"golang.org/x/sync/errgroup"
)

type CheckOptions struct {
	FastCheck bool
}

type checkContext struct {
	emitter *events.Emitter
	size    atomic.Uint64
	errors  atomic.Uint64

	skippedFiles    atomic.Uint64
	skippedDirs     atomic.Uint64
	skippedSymlinks atomic.Uint64
	skippedXattrs   atomic.Uint64
	skippedSize     atomic.Uint64

	fileCount    uint64
	dirCount     uint64
	symlinkCount uint64
	totalSize    uint64
}

func (ctx *checkContext) merge(with *checkContext) {
	ctx.size.Add(with.size.Load())
	ctx.errors.Add(with.errors.Load())
	ctx.skippedFiles.Add(with.skippedFiles.Load())
	ctx.skippedDirs.Add(with.skippedDirs.Load())
	ctx.skippedSymlinks.Add(with.skippedSymlinks.Load())
	ctx.skippedXattrs.Add(with.skippedXattrs.Load())
	ctx.skippedSize.Add(with.skippedSize.Load())
}

var (
	ErrRootCorrupted   = errors.New("root corrupted")
	ErrObjectMissing   = errors.New("object is missing")
	ErrObjectCorrupted = errors.New("object corrupted")
	ErrChunkMissing    = errors.New("chunk is missing")
	ErrChunkCorrupted  = errors.New("chunk corrupted")
)

func checkChunk(snap *Snapshot, chunk *objects.Chunk, hasher hash.Hash, fast bool, checkCtx *checkContext) error {
	chunkStatus, err := snap.checkCache.GetChunkStatus(chunk.ContentMAC, fast)
	if err != nil {
		return err
	}

	// if chunkStatus is nil, we've never seen this chunk and we
	// have to process it.  It is zero if it's fine, or an error
	// otherwise.
	var seen bool
	if chunkStatus != nil {
		if len(chunkStatus) != 0 {
			return fmt.Errorf("%s", string(chunkStatus))
		}
		if fast {
			return nil
		}
		seen = true
	}

	emitter := checkCtx.emitter
	emitter.Chunk(chunk.ContentMAC)

	if fast {
		if !snap.repository.BlobExists(resources.RT_CHUNK, chunk.ContentMAC) {
			emitter.ChunkError(chunk.ContentMAC, ErrChunkMissing)
			snap.checkCache.PutChunkStatus(chunk.ContentMAC, fast, []byte(ErrChunkMissing.Error()))
			return ErrChunkMissing
		}
		emitter.ChunkOk(chunk.ContentMAC)
		snap.checkCache.PutChunkStatus(chunk.ContentMAC, fast, []byte(""))
		return nil
	}

	data, err := snap.repository.GetBlobBytes(resources.RT_CHUNK, chunk.ContentMAC)
	if err != nil {
		emitter.ChunkError(chunk.ContentMAC, ErrChunkMissing)
		snap.checkCache.PutChunkStatus(chunk.ContentMAC, fast, []byte(ErrChunkMissing.Error()))
		return ErrChunkMissing
	}

	hasher.Write(data)
	if seen {
		return nil
	}

	mac := snap.repository.ComputeMAC(data)
	if !bytes.Equal(mac[:], chunk.ContentMAC[:]) {
		emitter.ChunkError(chunk.ContentMAC, ErrChunkCorrupted)
		snap.checkCache.PutChunkStatus(chunk.ContentMAC, fast, []byte(ErrChunkCorrupted.Error()))
		return ErrChunkCorrupted
	}

	emitter.ChunkOk(chunk.ContentMAC)
	snap.checkCache.PutChunkStatus(chunk.ContentMAC, fast, []byte(""))
	return nil
}

func checkObject(snap *Snapshot, fileEntry *vfs.Entry, fast bool, checkCtx *checkContext) error {
	objectStatus, err := snap.checkCache.GetObjectStatus(fileEntry.Object, fast)
	if err != nil {
		return err
	}

	// if objectStatus is nil, we've never seen this object and we
	// have to process it.  It is zero if it's fine, or an error
	// otherwise.
	if objectStatus != nil {
		if len(objectStatus) != 0 {
			return fmt.Errorf("%s", string(objectStatus))
		}
		return nil
	}

	emmiter := checkCtx.emitter

	object, err := snap.LookupObject(fileEntry.Object)
	if err != nil {
		emmiter.ObjectError(fileEntry.Object, err)
		snap.checkCache.PutObjectStatus(fileEntry.Object, fast, []byte(ErrObjectMissing.Error()))
		return ErrObjectMissing
	}

	hasher := snap.repository.GetMACHasher()
	emmiter.Object(object.ContentMAC)

	var failed bool
	for i := range object.Chunks {
		if err := checkChunk(snap, &object.Chunks[i], hasher, fast, checkCtx); err != nil {
			failed = true
		}
	}

	if failed {
		emmiter.ObjectError(object.ContentMAC, ErrObjectCorrupted)
		snap.checkCache.PutObjectStatus(fileEntry.Object, fast, []byte(ErrObjectCorrupted.Error()))
		return ErrObjectCorrupted
	}

	if !fast {
		if !bytes.Equal(hasher.Sum(nil), object.ContentMAC[:]) {
			emmiter.ObjectError(object.ContentMAC, ErrObjectCorrupted)
			snap.checkCache.PutObjectStatus(fileEntry.Object, fast, []byte(ErrObjectCorrupted.Error()))
			return ErrObjectCorrupted
		}
	}
	emmiter.ObjectOk(object.ContentMAC)
	snap.checkCache.PutObjectStatus(fileEntry.Object, fast, []byte(""))
	return nil
}
func checkEntry(snap *Snapshot, opts *CheckOptions, entrypath string, e *vfs.Entry, wg *errgroup.Group, checkCtx *checkContext) error {
	entryMAC := e.MAC
	entryStatus, err := snap.checkCache.GetVFSEntryStatus(entryMAC, opts.FastCheck)
	if err != nil {
		return err
	}

	emitter := checkCtx.emitter
	mode := e.Stat().Mode()

	if entryStatus != nil {
		if len(entryStatus) != 0 {
			return fmt.Errorf("%s", string(entryStatus))
		}

		mode := e.Stat().Mode()
		switch {
		case mode.IsDir():
			checkCtx.skippedDirs.Add(1)
		case mode&os.ModeSymlink != 0:
			checkCtx.skippedSymlinks.Add(1)
		case mode.IsRegular():
			checkCtx.skippedFiles.Add(1)
			checkCtx.skippedSize.Add(uint64(e.Stat().Size()))
		default:
		}
		return nil
	}

	if mode.IsDir() {
		emitter.Directory(entrypath)
		emitter.DirectoryOk(entrypath, e.FileInfo)
		snap.checkCache.PutVFSEntryStatus(entryMAC, opts.FastCheck, []byte(""))
		return nil
	}

	if mode&os.ModeSymlink != 0 {
		emitter.Symlink(entrypath)
		emitter.SymlinkOk(entrypath)
		snap.checkCache.PutVFSEntryStatus(entryMAC, opts.FastCheck, []byte(""))
		return nil
	}

	if !mode.IsRegular() {
		snap.checkCache.PutVFSEntryStatus(entryMAC, opts.FastCheck, []byte(""))
		return nil
	}

	emitter.File(entrypath)

	wg.Go(func() error {
		err := checkObject(snap, e, opts.FastCheck, checkCtx)
		if err != nil {
			emitter.FileError(entrypath, err)
			checkCtx.errors.Add(1)
			snap.checkCache.PutVFSEntryStatus(entryMAC, opts.FastCheck, []byte(err.Error()))
			return err
		}

		emitter.FileOk(entrypath, *e.Stat())
		checkCtx.size.Add(uint64(e.Stat().Size()))
		snap.checkCache.PutVFSEntryStatus(entryMAC, opts.FastCheck, []byte(""))
		return nil
	})

	return nil
}

func (sv *SourceView) check(pathname string, opts *CheckOptions, sCheckCtx *checkContext, svCheckCtx *checkContext) error {
	emitter := sCheckCtx.emitter
	vfsStatus, err := sv.snapshot.checkCache.GetVFSStatus(sv.Header().VFS.Root, pathname, opts.FastCheck)
	if err != nil {
		return err
	}

	// if vfsStatus is nil, we've never seen this vfs and we have
	// to process it.  It is zero if it's fine, or an error
	// otherwise.
	if vfsStatus != nil {
		if len(vfsStatus) != 0 {
			return fmt.Errorf("%s", string(vfsStatus))
		}
		summary := sv.Summary()
		svCheckCtx.skippedFiles.Store(summary.Directory.Files + summary.Below.Files)
		svCheckCtx.skippedDirs.Store(summary.Directory.Directories + summary.Below.Directories - uint64(len(strings.Split(pathname, "/"))-2))
		svCheckCtx.skippedSymlinks.Store(summary.Directory.Symlinks + summary.Below.Symlinks)
		svCheckCtx.skippedSize.Store(summary.Directory.Size + summary.Below.Size)
		return nil
	}

	fs, err := sv.Filesystem()
	if err != nil {
		return err
	}

	wg := new(errgroup.Group)
	wg.SetLimit(int(sv.snapshot.AppContext().MaxConcurrency))

	var (
		failed          bool
		skippedFiles    = sCheckCtx.skippedFiles.Load()
		skippedDirs     = sCheckCtx.skippedDirs.Load()
		skippedSymlinks = sCheckCtx.skippedSymlinks.Load()
		skippedSize     = sCheckCtx.skippedSize.Load()
	)
	err = fs.WalkDir(pathname, func(entrypath string, e *vfs.Entry, err error) error {
		if err != nil {
			emitter.PathError(entrypath, err)
			svCheckCtx.errors.Add(1)
			return err
		}

		if err := sv.snapshot.AppContext().Err(); err != nil {
			return err
		}

		emitter.Path(entrypath)
		if err := checkEntry(sv.snapshot, opts, entrypath, e, wg, svCheckCtx); err != nil {
			emitter.PathError(entrypath, err)

			// don't stop at the first error; we need to
			// process all the entries to report all the
			// findings.
			failed = true
		} else {
			emitter.PathOk(entrypath)
		}

		fileCount := clamp(sCheckCtx.fileCount, svCheckCtx.skippedFiles.Load()+skippedFiles)
		dirCount := clamp(sCheckCtx.dirCount, svCheckCtx.skippedDirs.Load()+skippedDirs)
		symlinkCount := clamp(sCheckCtx.symlinkCount, svCheckCtx.skippedSymlinks.Load()+skippedSymlinks)
		totalSize := clamp(sCheckCtx.totalSize, svCheckCtx.skippedSize.Load()+skippedSize)
		skippedXattrs := sCheckCtx.skippedXattrs.Load() + svCheckCtx.skippedXattrs.Load()

		emitter.FilesystemSummary(fileCount, dirCount, symlinkCount, skippedXattrs, totalSize)
		return nil
	})

	if err != nil {
		sv.snapshot.checkCache.PutVFSStatus(sv.Header().VFS.Root, pathname, opts.FastCheck, []byte(err.Error()))
		wg.Wait()
		return err
	}
	if err := wg.Wait(); err != nil {
		sv.snapshot.checkCache.PutVFSStatus(sv.Header().VFS.Root, pathname, opts.FastCheck, []byte(err.Error()))
		return err
	}
	if failed {
		sv.snapshot.checkCache.PutVFSStatus(sv.Header().VFS.Root, pathname, opts.FastCheck,
			[]byte(ErrRootCorrupted.Error()))
		return ErrRootCorrupted
	}

	sv.snapshot.checkCache.PutVFSStatus(sv.Header().VFS.Root, pathname, opts.FastCheck, []byte(""))
	return nil
}

// Deprecated: use CheckSourceViews
func (snap *Snapshot) Check(pathname string, opts *CheckOptions) error {
	return CheckSourceViews(snap.sourceViews, pathname, opts)
}

func CheckSourceViews(svs []*SourceView, pathname string, opts *CheckOptions) error {
	if len(svs) > 1 && pathname != "" {
		return fmt.Errorf("passing a path (%s) only works on a single source", pathname)
	}
	if len(svs) == 0 {
		return nil
	}

	snap := svs[0].snapshot
	for _, sv := range svs {
		if sv.snapshot != snap {
			return fmt.Errorf("sourceviews from different snapshots is not allowed")
		}
	}

	emitter := snap.Emitter("check")
	defer emitter.Close()

	t0 := time.Now()
	target := snap.repository.Origin()
	rBytesSaved, wBytesSaved := snap.repository.RBytes(), snap.repository.WBytes()

	var fileCount, dirCount, symlinkCount, totalSize, skippedXattrs uint64
	svCheckCtxs := make([]*checkContext, len(svs))
	for i, sv := range svs {
		summary := sv.Summary()
		svFileCount := summary.Directory.Files + summary.Below.Files
		svDirCount := summary.Directory.Directories + summary.Below.Directories - uint64(len(strings.Split(pathname, "/"))-2)
		svSymlinkCount := summary.Directory.Symlinks + summary.Below.Symlinks
		svSize := summary.Directory.Size + summary.Below.Size

		svCheckCtxs[i] = &checkContext{
			emitter:      emitter,
			fileCount:    svFileCount,
			dirCount:     svDirCount,
			symlinkCount: svSymlinkCount,
			totalSize:    svSize,
		}

		fileCount += svFileCount
		dirCount += svDirCount
		symlinkCount += svSymlinkCount
		totalSize += svSize
	}

	checkCtx := &checkContext{
		emitter:      emitter,
		fileCount:    fileCount,
		dirCount:     dirCount,
		symlinkCount: symlinkCount,
		totalSize:    totalSize,
	}

	emitter.FilesystemSummary(fileCount, dirCount, symlinkCount, 0, totalSize)
	for i, svCheckCtx := range svCheckCtxs {
		sv := svs[i]
		err := sv.check(pathname, opts, checkCtx, svCheckCtx)

		fileCount = clamp(fileCount, svCheckCtx.skippedFiles.Load())
		dirCount = clamp(dirCount, svCheckCtx.skippedDirs.Load())
		symlinkCount = clamp(symlinkCount, svCheckCtx.skippedSymlinks.Load())
		skippedXattrs += svCheckCtx.skippedXattrs.Load()
		totalSize = clamp(totalSize, svCheckCtx.skippedSize.Load())

		checkCtx.merge(svCheckCtx)

		if err != nil {
			rBytesSaved = snap.repository.RBytes() - rBytesSaved
			wBytesSaved = snap.repository.WBytes() - wBytesSaved
			emitter.Result(target, checkCtx.size.Load(), checkCtx.errors.Load(), time.Since(t0), rBytesSaved, wBytesSaved)
			return err
		}

		emitter.FilesystemSummary(fileCount, dirCount, symlinkCount, skippedXattrs, totalSize)
	}

	rBytesSaved = snap.repository.RBytes() - rBytesSaved
	wBytesSaved = snap.repository.WBytes() - wBytesSaved
	emitter.Result(target, checkCtx.size.Load(), checkCtx.errors.Load(), time.Since(t0), rBytesSaved, wBytesSaved)

	return nil
}

func clamp(prev uint64, minus uint64) uint64 {
	if minus <= prev {
		return prev - minus
	} else {
		return 0
	}
}
