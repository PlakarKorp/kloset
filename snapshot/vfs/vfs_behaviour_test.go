package vfs_test

import (
	"bytes"
	"encoding/binary"
	"io"
	iofs "io/fs"
	"math/rand/v2"
	"os"
	"sort"
	"testing"

	"github.com/PlakarKorp/kloset/compression"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

func symRec(p, target string) *connectors.Record {
	return connectors.NewRecord(p, target, objects.FileInfo{
		Lname: pathBase(p), Lmode: os.ModeSymlink | 0777,
	}, nil, nil)
}

func pathBase(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[i+1:]
		}
	}
	return p
}

// generateTreeSnapshot builds:
//
//	/dir/{a.txt,b.txt,c.txt,sub/,sub/d.txt}
//	/dir2/x.txt          (a sibling sharing /dir's prefix)
//	/empty/
//	/dangling -> /nowhere
//	/dirlink  -> /dir    (absolute directory symlink)
//	/rellink  -> dir     (relative directory symlink)
//
// plus errors on /dir/bad1, /dir/bad2 and /dir2/bad3.
func generateTreeSnapshot(t *testing.T) (*repository.Repository, *snapshot.Snapshot) {
	t.Helper()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := ptesting.GenerateSnapshot(t, repo, nil,
		ptesting.WithGenerator(func(ch chan<- *connectors.Record) {
			ch <- dirRec("/")
			ch <- dirRec("/dir")
			ch <- fileRec("/dir/a.txt", "content a")
			ch <- fileRec("/dir/b.txt", "content b")
			ch <- fileRec("/dir/c.txt", "content c")
			ch <- dirRec("/dir/sub")
			ch <- fileRec("/dir/sub/d.txt", "content d")
			ch <- dirRec("/dir2")
			ch <- fileRec("/dir2/x.txt", "content x")
			ch <- dirRec("/empty")
			ch <- symRec("/dangling", "/nowhere")
			ch <- symRec("/dirlink", "/dir")
			ch <- symRec("/rellink", "dir")
			ch <- connectors.NewError("/dir/bad1", os.ErrPermission)
			ch <- connectors.NewError("/dir/bad2", os.ErrPermission)
			ch <- connectors.NewError("/dir2/bad3", os.ErrPermission)
		}),
	)
	t.Cleanup(func() { snap.Close() })
	return repo, snap
}

func treeFilesystem(t *testing.T) (*repository.Repository, *snapshot.Snapshot, *vfs.Filesystem) {
	t.Helper()
	repo, snap := generateTreeSnapshot(t)
	fsc, err := snap.Filesystem()
	require.NoError(t, err)
	return repo, snap, fsc
}

func openDir(t *testing.T, fsc *vfs.Filesystem, p string) iofs.ReadDirFile {
	t.Helper()
	f, err := fsc.Open(p)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })
	d, ok := f.(iofs.ReadDirFile)
	require.True(t, ok)
	return d
}

func direntNames(entries []iofs.DirEntry) []string {
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

// ReadDir(n > 0) returns at most n entries per call, every child exactly
// once, then (0, io.EOF).
func TestVdirReadDirPaged(t *testing.T) {
	_, _, fsc := treeFilesystem(t)
	d := openDir(t, fsc, "/dir")

	var all []iofs.DirEntry
	for {
		entries, err := d.ReadDir(3)
		if err == io.EOF {
			require.Empty(t, entries)
			break
		}
		require.NoError(t, err)
		require.NotEmpty(t, entries)
		require.LessOrEqual(t, len(entries), 3)
		all = append(all, entries...)
	}
	require.Equal(t, []string{"a.txt", "b.txt", "c.txt", "sub"}, direntNames(all))

	// still at end
	entries, err := d.ReadDir(1)
	require.ErrorIs(t, err, io.EOF)
	require.Empty(t, entries)
}

// ReadDir(n <= 0) returns all direct children in one call with a nil error,
// and does not leak entries of a sibling sharing the name prefix.
func TestVdirReadDirAll(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	entries, err := openDir(t, fsc, "/dir").ReadDir(-1)
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt", "b.txt", "c.txt", "sub"}, direntNames(entries))

	entries, err = openDir(t, fsc, "/dir2").ReadDir(0)
	require.NoError(t, err)
	require.Equal(t, []string{"x.txt"}, direntNames(entries))

	entries, err = openDir(t, fsc, "/").ReadDir(0)
	require.NoError(t, err)
	require.Equal(t, []string{"dangling", "dir", "dir2", "dirlink", "empty", "rellink"}, direntNames(entries))
}

func TestVdirReadDirEmptyPaged(t *testing.T) {
	_, _, fsc := treeFilesystem(t)
	entries, err := openDir(t, fsc, "/empty").ReadDir(1)
	require.ErrorIs(t, err, io.EOF)
	require.Empty(t, entries)
}

func TestVdirReadDirClosed(t *testing.T) {
	_, _, fsc := treeFilesystem(t)
	f, err := fsc.Open("/dir")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = f.(iofs.ReadDirFile).ReadDir(-1)
	require.ErrorIs(t, err, iofs.ErrClosed)
	_, err = f.Read(make([]byte, 1))
	require.ErrorIs(t, err, iofs.ErrClosed)
	_, err = f.(io.Seeker).Seek(0, io.SeekStart)
	require.ErrorIs(t, err, iofs.ErrClosed)
}

func TestGetEntryThroughDirectorySymlinks(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	e, err := fsc.GetEntry("/dirlink/a.txt")
	require.NoError(t, err)
	require.Equal(t, "/dir/a.txt", e.Path())

	e, err = fsc.GetEntry("/rellink/sub/d.txt")
	require.NoError(t, err)
	require.Equal(t, "/dir/sub/d.txt", e.Path())

	f, err := fsc.Open("/dirlink/sub/d.txt")
	require.NoError(t, err)
	data, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, "content d", string(data))
	require.NoError(t, f.Close())

	// The symlink itself resolves to its target directory.
	e, err = fsc.GetEntry("/dirlink")
	require.NoError(t, err)
	require.True(t, e.IsDir())
	require.Equal(t, "/dir", e.Path())

	_, err = fsc.GetEntry("/dirlink/nope")
	require.ErrorIs(t, err, iofs.ErrNotExist)
}

func TestGetEntryDanglingSymlink(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	_, err := fsc.GetEntry("/dangling")
	require.ErrorIs(t, err, iofs.ErrNotExist)

	e, err := fsc.GetEntryNoFollow("/dangling")
	require.NoError(t, err)
	require.Equal(t, "/nowhere", e.SymlinkTarget)
}

func TestChildrenBehaviour(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	_, err := fsc.Children("/dir/a.txt")
	require.ErrorIs(t, err, iofs.ErrInvalid)

	_, err = fsc.Children("/nope")
	require.ErrorIs(t, err, iofs.ErrNotExist)

	it, err := fsc.Children("/dir")
	require.NoError(t, err)
	var names []string
	for e, err := range it {
		require.NoError(t, err)
		names = append(names, e.Name())
	}
	sort.Strings(names)
	require.Equal(t, []string{"a.txt", "b.txt", "c.txt", "sub"}, names)

	n := 0
	for range it {
		n++
		break
	}
	require.Equal(t, 1, n)

	it, err = fsc.Children("/empty")
	require.NoError(t, err)
	for e, err := range it {
		t.Fatalf("unexpected child %v, %v", e, err)
	}
}

// Without a dirpack index, listings go through the VFS tree and must give the
// same direct children.
func TestChildrenWithoutDirpack(t *testing.T) {
	repo, snap := generateTreeSnapshot(t)
	v := snap.Header.GetSource(0).VFS
	fsc, err := vfs.NewFilesystem(repo, v.Root, v.Xattrs, v.Errors, nil)
	require.NoError(t, err)

	for dir, want := range map[string][]string{
		"/dir":   {"a.txt", "b.txt", "c.txt", "sub"},
		"/dir2":  {"x.txt"},
		"/empty": nil,
		"/":      {"dangling", "dir", "dir2", "dirlink", "empty", "rellink"},
	} {
		it, err := fsc.Children(dir)
		require.NoError(t, err)
		var names []string
		for e, err := range it {
			require.NoError(t, err)
			names = append(names, e.Name())
		}
		sort.Strings(names)
		require.Equal(t, want, names, dir)
	}

	it, err := fsc.Children("/dir")
	require.NoError(t, err)
	n := 0
	for range it {
		n++
		break
	}
	require.Equal(t, 1, n)
}

func TestFilesBelowPrefix(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	var paths []string
	for e, err := range fsc.Files("/dir") {
		require.NoError(t, err)
		paths = append(paths, e.Path())
	}
	sort.Strings(paths)
	require.Equal(t, []string{"/dir", "/dir/a.txt", "/dir/b.txt", "/dir/c.txt", "/dir/sub", "/dir/sub/d.txt"}, paths)

	// stop early, on both the prefix walk and the full scan
	for _, prefix := range []string{"/dir", "/"} {
		n := 0
		for _, err := range fsc.Files(prefix) {
			require.NoError(t, err)
			n++
			if n == 2 {
				break
			}
		}
		require.Equal(t, 2, n, prefix)
	}
}

func TestFilesMissingPrefix(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	var errs []error
	for e, err := range fsc.Files("/nope") {
		require.Nil(t, e)
		errs = append(errs, err)
	}
	require.Len(t, errs, 1)
	require.ErrorIs(t, errs[0], iofs.ErrNotExist)
}

func TestPathnamesAndFileMacsAgree(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	var paths []string
	for p, err := range fsc.Pathnames() {
		require.NoError(t, err)
		paths = append(paths, p)
	}
	require.Contains(t, paths, "/dir/sub/d.txt")
	require.Contains(t, paths, "/dangling")

	it, err := fsc.FileMacs()
	require.NoError(t, err)
	macs := 0
	for mac, err := range it {
		require.NoError(t, err)
		require.NotEqual(t, objects.MAC{}, mac)
		macs++
	}
	require.Equal(t, len(paths), macs)

	n := 0
	for range fsc.Pathnames() {
		n++
		break
	}
	require.Equal(t, 1, n)

	it, err = fsc.FileMacs()
	require.NoError(t, err)
	n = 0
	for range it {
		n++
		break
	}
	require.Equal(t, 1, n)
}

func TestErrorsBeneath(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	collect := func(beneath string) []string {
		var names []string
		for item, err := range fsc.Errors(beneath) {
			require.NoError(t, err)
			names = append(names, item.Name)
		}
		sort.Strings(names)
		return names
	}

	require.Equal(t, []string{"/dir/bad1", "/dir/bad2"}, collect("/dir"))
	require.Equal(t, []string{"/dir/bad1", "/dir/bad2"}, collect("/dir/"))
	require.Equal(t, []string{"/dir2/bad3"}, collect("/dir2"))
	require.Equal(t, []string{"/dir/bad1", "/dir/bad2", "/dir2/bad3"}, collect("/"))
	require.Empty(t, collect("/empty"))

	n := 0
	for _, err := range fsc.Errors("/") {
		require.NoError(t, err)
		n++
		break
	}
	require.Equal(t, 1, n)
}

func TestResolveUnknownMACs(t *testing.T) {
	repo, snap, fsc := treeFilesystem(t)
	bogus := objects.MAC{0xde, 0xad}

	_, err := fsc.ResolveEntry(bogus)
	require.Error(t, err)

	_, err = fsc.ResolveXattr(bogus)
	require.Error(t, err)

	v := snap.Header.GetSource(0).VFS
	_, err = vfs.NewFilesystem(repo, bogus, v.Xattrs, v.Errors, nil)
	require.Error(t, err)
	_, err = vfs.NewFilesystem(repo, v.Root, bogus, v.Errors, nil)
	require.Error(t, err)
	_, err = vfs.NewFilesystem(repo, v.Root, v.Xattrs, bogus, nil)
	require.Error(t, err)
	_, err = vfs.NewFilesystemWithCache(repo, bogus, v.Xattrs, v.Errors, nil)
	require.Error(t, err)
}

func TestGetEntryForBackupMissing(t *testing.T) {
	_, snap := generateTreeSnapshot(t)
	fsc, err := snap.FilesystemWithCache()
	require.NoError(t, err)

	e, err := fsc.GetEntryForBackup("dir/a.txt")
	require.NoError(t, err)
	require.Equal(t, "/dir/a.txt", e.Path())

	// /dir is now cached: a missing sibling is answered from the cache.
	_, err = fsc.GetEntryForBackup("/dir/zzz")
	require.ErrorIs(t, err, iofs.ErrNotExist)

	// unknown parent directory
	_, err = fsc.GetEntryForBackup("/nope/zzz")
	require.ErrorIs(t, err, iofs.ErrNotExist)
}

// Once the repository content is gone, iterators must report the failure
// (and stop) rather than silently yield nothing or hang.
func TestIteratorsReportBackendFailure(t *testing.T) {
	repo, _, fsc := treeFilesystem(t)
	for mac, err := range repo.ListPackfiles() {
		require.NoError(t, err)
		require.NoError(t, repo.DeletePackfile(mac))
	}

	sawErr := func(seq func(func(*vfs.Entry, error) bool)) bool {
		for _, err := range seq {
			if err != nil {
				return true
			}
		}
		return false
	}
	require.True(t, sawErr(fsc.Files("/")), "Files(/)")
	require.True(t, sawErr(fsc.Files("/dir")), "Files(/dir)")

	errSeen := false
	for _, err := range fsc.Errors("/") {
		if err != nil {
			errSeen = true
		}
	}
	require.True(t, errSeen, "Errors")

	_, err := fsc.GetEntry("/dir/a.txt")
	require.Error(t, err)
}

func randomContent(n int) []byte {
	r := rand.New(rand.NewPCG(1, 2))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// generateMultiChunk stores a random file large enough to be split into
// several chunks.
func generateMultiChunk(t *testing.T, content []byte) *vfs.Filesystem {
	t.Helper()
	return generateBlob(t, ptesting.GenerateRepository(t, nil, nil, nil), content)
}

// generateBlob stores content as /blob in a snapshot of repo.
func generateBlob(t *testing.T, repo *repository.Repository, content []byte) *vfs.Filesystem {
	t.Helper()
	snap := ptesting.GenerateSnapshot(t, repo, nil,
		ptesting.WithGenerator(func(ch chan<- *connectors.Record) {
			ch <- dirRec("/")
			ch <- connectors.NewRecord("/blob", "", objects.FileInfo{
				Lname: "blob", Lmode: 0644, Lsize: int64(len(content)),
			}, nil, func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(content)), nil
			})
		}),
	)
	t.Cleanup(func() { snap.Close() })
	fsc, err := snap.Filesystem()
	require.NoError(t, err)
	return fsc
}

func TestReadAtContract(t *testing.T) {
	content := randomContent(6 << 20)
	size := int64(len(content))
	fsc := generateMultiChunk(t, content)

	entry, err := fsc.GetEntry("/blob")
	require.NoError(t, err)
	chunks := entry.ResolvedObject.Chunks
	require.Greater(t, len(chunks), 2, "need several chunks")

	f, err := entry.Open(fsc)
	require.NoError(t, err)
	defer f.Close()
	ra := f.(io.ReaderAt)

	// spans the boundaries between the first three chunks
	b0 := int64(chunks[0].Length)
	b1 := b0 + int64(chunks[1].Length)
	off := b0 - 100
	buf := make([]byte, b1-off+100)
	n, err := ra.ReadAt(buf, off)
	require.NoError(t, err)
	require.Equal(t, len(buf), n)
	require.True(t, bytes.Equal(content[off:off+int64(n)], buf))

	// exactly up to the end: n == len(p), err is nil or io.EOF
	buf = make([]byte, 4096)
	n, err = ra.ReadAt(buf, size-4096)
	if err != nil {
		require.ErrorIs(t, err, io.EOF)
	}
	require.Equal(t, 4096, n)
	require.True(t, bytes.Equal(content[size-4096:], buf))

	// short read at the end: n < len(p) must come with io.EOF, and nothing
	// past the end is written.
	buf = bytes.Repeat([]byte{0xAA}, 1000)
	n, err = ra.ReadAt(buf, size-10)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 10, n)
	require.True(t, bytes.Equal(content[size-10:], buf[:10]))
	require.True(t, bytes.Equal(bytes.Repeat([]byte{0xAA}, 990), buf[10:]))

	// at and past the end
	n, err = ra.ReadAt(make([]byte, 10), size)
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, n)
	n, err = ra.ReadAt(make([]byte, 10), size+1000)
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, n)

	// negative offset
	n, err = ra.ReadAt(make([]byte, 10), -1)
	require.Error(t, err)
	require.Zero(t, n)
}

// ReadAt neither affects nor is affected by the Read/Seek offset.
func TestReadAtIndependentOfOffset(t *testing.T) {
	content := randomContent(3 << 20)
	fsc := generateMultiChunk(t, content)

	f, err := fsc.Open("/blob")
	require.NoError(t, err)
	defer f.Close()

	head := make([]byte, 1000)
	_, err = io.ReadFull(f, head)
	require.NoError(t, err)
	require.True(t, bytes.Equal(content[:1000], head))

	mid := make([]byte, 5000)
	n, err := f.(io.ReaderAt).ReadAt(mid, 2<<20)
	require.NoError(t, err)
	require.Equal(t, len(mid), n)
	require.True(t, bytes.Equal(content[2<<20:2<<20+5000], mid))

	pos, err := f.(io.Seeker).Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	require.Equal(t, int64(1000), pos)

	rest, err := io.ReadAll(f)
	require.NoError(t, err)
	require.True(t, bytes.Equal(content[1000:], rest))
}

// compressibleContent is n bytes that compress well, no two chunks alike.
func compressibleContent(n int) []byte {
	b := make([]byte, n)
	for i := 0; i+8 <= n; i += 4096 {
		binary.BigEndian.PutUint64(b[i:], uint64(i))
	}
	return b
}

// compressedReader stores content in a compressing repository and opens it
// without readahead, the way xattrs and dirpacks are read.
func compressedReader(t *testing.T, content []byte) *vfs.ObjectReader {
	t.Helper()
	repo := ptesting.GenerateRepositoryWithConfig(t, nil, nil, nil, func(c *storage.Configuration) {
		c.Compression = compression.NewDefaultConfiguration()
		c.Chunking.MinSize, c.Chunking.NormalSize, c.Chunking.MaxSize = 64<<10, 256<<10, 1<<20
	})
	entry, err := generateBlob(t, repo, content).GetEntry("/blob")
	require.NoError(t, err)
	return vfs.NewObjectReader(repo, entry.ResolvedObject, entry.Size(), -1)
}

// One read of compressed data must not decode it all.
func TestObjectReaderBoundsDecodedBytes(t *testing.T) {
	const size = 64 << 20
	rd := compressedReader(t, compressibleContent(size))

	n, err := rd.Read(make([]byte, size))
	require.NoError(t, err)
	// 32 MiB and the chunk that crosses them
	require.Less(t, n, 33<<20)
}

// Stopping a prefetch short of what was fetched loses no byte, from the
// start or after a seek.
func TestObjectReaderCompressed(t *testing.T) {
	content := compressibleContent(72 << 20)
	rd := compressedReader(t, content)
	limit := int64(len(content)) + 1

	got, err := io.ReadAll(io.LimitReader(rd, limit))
	require.NoError(t, err)
	require.True(t, bytes.Equal(content, got))

	off := len(content)/2 + 1
	_, err = rd.Seek(int64(off), io.SeekStart)
	require.NoError(t, err)
	got, err = io.ReadAll(io.LimitReader(rd, limit))
	require.NoError(t, err)
	require.True(t, bytes.Equal(content[off:], got))
}

func TestVfileClosedOperations(t *testing.T) {
	_, _, fsc := treeFilesystem(t)
	f, err := fsc.Open("/dir/a.txt")
	require.NoError(t, err)
	require.NoError(t, f.Close())

	_, err = f.Read(make([]byte, 1))
	require.ErrorIs(t, err, iofs.ErrClosed)
	_, err = f.(io.Seeker).Seek(0, io.SeekStart)
	require.ErrorIs(t, err, iofs.ErrClosed)
	_, err = f.(io.ReaderAt).ReadAt(make([]byte, 1), 0)
	require.ErrorIs(t, err, iofs.ErrClosed)
	_, err = f.Stat()
	require.ErrorIs(t, err, iofs.ErrClosed)
	require.ErrorIs(t, f.Close(), iofs.ErrClosed)
}

func TestUpdateWithFileSummaryModes(t *testing.T) {
	var s vfs.Summary
	for _, m := range []iofs.FileMode{
		0644,
		0644 | iofs.ModeSetuid | iofs.ModeSetgid,
		iofs.ModeDir | iofs.ModeSticky | 0777,
		iofs.ModeSymlink | 0777,
		iofs.ModeDevice | 0600,
		iofs.ModeDevice | iofs.ModeCharDevice | 0600,
		iofs.ModeNamedPipe | 0600,
		iofs.ModeSocket | 0600,
		iofs.ModeIrregular,
	} {
		s.UpdateWithFileSummary(&vfs.FileSummary{Mode: m, Size: 1, ModTime: 1, Entropy: 4})
	}

	d := s.Directory
	require.Equal(t, uint64(3), d.Files) // two regular files and the irregular one
	require.Equal(t, uint64(1), d.Directories)
	require.Equal(t, uint64(1), d.Symlinks)
	require.Equal(t, uint64(2), d.Devices)
	require.Equal(t, uint64(1), d.Pipes)
	require.Equal(t, uint64(1), d.Sockets)
	require.Equal(t, uint64(1), d.Setuid)
	require.Equal(t, uint64(1), d.Setgid)
	require.Equal(t, uint64(1), d.Sticky)
	require.Equal(t, uint64(9), d.Size)
}

func TestUpdateWithFileSummaryStats(t *testing.T) {
	var s vfs.Summary
	files := []vfs.FileSummary{
		{Mode: 0644, Size: 50, ModTime: 200, Entropy: 1.0, Objects: 1, Chunks: 2, ContentType: "text/plain"},
		{Mode: 0644, Size: 10, ModTime: 300, Entropy: 7.5, Objects: 1, Chunks: 3, ContentType: "image/png"},
		{Mode: 0644, Size: 90, ModTime: 100, Entropy: 5.0, ContentType: "audio/ogg"},
		{Mode: 0644, Size: 20, ModTime: 150, Entropy: 3.0, ContentType: "video/mp4"},
		{Mode: 0644, Size: 30, ModTime: 160, Entropy: 3.0, ContentType: "application/pdf"},
		{Mode: 0644, Size: 40, ModTime: 170, Entropy: 3.0, ContentType: "chemical/x-pdb"},
		{Mode: 0644, Size: 60, ModTime: 180, Entropy: 3.0},
	}
	for i := range files {
		s.UpdateWithFileSummary(&files[i])
	}

	d := s.Directory
	require.Equal(t, uint64(7), d.Files)
	require.Equal(t, uint64(2), d.Objects)
	require.Equal(t, uint64(5), d.Chunks)
	require.Equal(t, uint64(10), d.MinSize)
	require.Equal(t, uint64(90), d.MaxSize)
	require.Equal(t, uint64(300), d.Size)
	require.Equal(t, int64(100), d.MinModTime)
	require.Equal(t, int64(300), d.MaxModTime)
	require.Equal(t, 1.0, d.MinEntropy)
	require.Equal(t, 7.5, d.MaxEntropy)
	require.InDelta(t, 25.5, d.SumEntropy, 1e-9)
	require.Equal(t, uint64(1), d.LoEntropy)
	require.Equal(t, uint64(1), d.HiEntropy)
	require.Equal(t, uint64(1), d.MIMEText)
	require.Equal(t, uint64(1), d.MIMEImage)
	require.Equal(t, uint64(1), d.MIMEAudio)
	require.Equal(t, uint64(1), d.MIMEVideo)
	require.Equal(t, uint64(1), d.MIMEApplication)
	require.Equal(t, uint64(1), d.MIMEOther)
}

func TestSummaryFromBytesErrors(t *testing.T) {
	_, err := vfs.FileSummaryFromBytes([]byte{0xc1})
	require.Error(t, err)
	_, err = vfs.SummaryFromBytes([]byte{0xc1})
	require.Error(t, err)

	fsum := &vfs.FileSummary{Size: 42, Mode: 0644, ContentType: "text/plain", Entropy: 3.5}
	raw, err := fsum.Serialize()
	require.NoError(t, err)
	back, err := vfs.FileSummaryFromBytes(raw)
	require.NoError(t, err)
	require.Equal(t, fsum, back)
}

// fs.ReadDirFile: with n <= 0, reaching the end of the directory is a success
// and yields a nil error, even when there is nothing (left) to return.
func TestVdirReadDirAllAtEnd(t *testing.T) {
	_, _, fsc := treeFilesystem(t)

	entries, err := openDir(t, fsc, "/empty").ReadDir(-1)
	require.NoError(t, err)
	require.Empty(t, entries)

	d := openDir(t, fsc, "/dir")
	_, err = d.ReadDir(-1)
	require.NoError(t, err)
	entries, err = d.ReadDir(-1)
	require.NoError(t, err)
	require.Empty(t, entries)
}
