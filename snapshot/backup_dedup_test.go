package snapshot_test

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// Tests for the VFS-cache dedup decision (checkVFSCache) and for not mutating
// the importer's records.

func dedupDir(p, name string) *connectors.Record {
	return connectors.NewRecord(p, "", objects.FileInfo{Lname: name, Lmode: os.ModeDir | 0755}, nil, nil)
}

func xattrValue(p, name string) string {
	return fmt.Sprintf("%s:%s", p, name)
}

// emitFileWithXattrs sends a file record carrying names, then ranges over the
// very same slice to emit one xattr record per name, like the fs importer
// does. opens counts how often the file content is read: a VFS cache hit
// never opens it.
func emitFileWithXattrs(ch chan<- *connectors.Record, p, content string, names []string, opens *atomic.Int32) {
	ch <- connectors.NewRecord(p, "", objects.FileInfo{
		Lname: p[strings.LastIndex(p, "/")+1:], Lmode: 0644, Lsize: int64(len(content)),
	}, names, func() (io.ReadCloser, error) {
		opens.Add(1)
		return io.NopCloser(strings.NewReader(content)), nil
	})
	for _, name := range names {
		ch <- connectors.NewXattr(p, name, objects.AttributeExtended, func() (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(xattrValue(p, name))), nil
		})
	}
}

func requireXattrs(t *testing.T, snap *snapshot.Snapshot, p string, want []string) {
	t.Helper()
	fs, err := snap.Filesystem()
	require.NoError(t, err)

	e, err := fs.GetEntry(p)
	require.NoError(t, err)
	require.Equal(t, slices.Sorted(slices.Values(want)), e.ExtendedAttributes, p)

	for _, name := range want {
		rd, err := e.Xattr(fs, name)
		require.NoError(t, err, "%s %s", p, name)
		data, err := io.ReadAll(rd)
		require.NoError(t, err)
		require.Equal(t, xattrValue(p, name), string(data), "%s %s", p, name)
	}
}

// The entry stores the names sorted, the importer sends them in syscall
// order: a file whose xattrs aren't already sorted must still hit the cache.
func TestVFSCacheHitsWithUnsortedXattrs(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	var opens atomic.Int32
	names := []string{"user.zeta", "user.alpha", "user.mid"}
	tree := func(ch chan<- *connectors.Record) {
		ch <- dedupDir("/", "/")
		ch <- dedupDir("/d", "d")
		emitFileWithXattrs(ch, "/d/f.txt", "content", names, &opens)
	}

	first := backupOnce(t, repo, "x-1", nil, 0, tree)
	defer first.Close()
	require.Equal(t, int32(1), opens.Load())

	firstFS, err := first.FilesystemWithCache()
	require.NoError(t, err)
	second := backupOnce(t, repo, "x-2", firstFS, 0, tree)
	defer second.Close()

	require.Equal(t, int32(1), opens.Load(), "unchanged file must come from the VFS cache")
	requireXattrs(t, second, "/d/f.txt", names)
	require.Equal(t, []string{"user.zeta", "user.alpha", "user.mid"}, names, "record slice must be left untouched")
	require.NoError(t, second.Check("/", &snapshot.CheckOptions{}))
}

// Changing only the xattr set (stat unchanged) must miss the cache.
func TestVFSCacheMissesOnXattrChange(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	var opens atomic.Int32
	tree := func(names []string) func(chan<- *connectors.Record) {
		return func(ch chan<- *connectors.Record) {
			ch <- dedupDir("/", "/")
			ch <- dedupDir("/d", "d")
			emitFileWithXattrs(ch, "/d/f.txt", "content", names, &opens)
		}
	}

	first := backupOnce(t, repo, "x-1", nil, 0, tree([]string{"user.a"}))
	defer first.Close()

	firstFS, err := first.FilesystemWithCache()
	require.NoError(t, err)
	second := backupOnce(t, repo, "x-2", firstFS, 0, tree([]string{"user.b", "user.a"}))
	defer second.Close()

	require.Equal(t, int32(2), opens.Load(), "xattr change must not be served from the VFS cache")
	requireXattrs(t, second, "/d/f.txt", []string{"user.a", "user.b"})
}

// A symlink whose target changed but whose stat didn't (an importer that
// doesn't report a new inode) must miss the cache and record the new target.
func TestVFSCacheMissesOnSymlinkRetarget(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	tree := func(target string) func(chan<- *connectors.Record) {
		return func(ch chan<- *connectors.Record) {
			ch <- dedupDir("/", "/")
			ch <- dedupDir("/d", "d")
			for _, name := range []string{"f.txt", "g.txt"} {
				content := "content of " + name
				ch <- connectors.NewRecord("/d/"+name, "", objects.FileInfo{
					Lname: name, Lmode: 0644, Lsize: int64(len(content)),
				}, nil, func() (io.ReadCloser, error) {
					return io.NopCloser(strings.NewReader(content)), nil
				})
			}
			ch <- connectors.NewRecord("/d/lnk", target, objects.FileInfo{
				Lname: "lnk", Lmode: os.ModeSymlink | 0777,
			}, nil, nil)
		}
	}

	first := backupOnce(t, repo, "l-1", nil, 0, tree("f.txt"))
	defer first.Close()

	firstFS, err := first.FilesystemWithCache()
	require.NoError(t, err)
	second := backupOnce(t, repo, "l-2", firstFS, 0, tree("g.txt"))
	defer second.Close()

	fs, err := second.Filesystem()
	require.NoError(t, err)
	lnk, err := fs.GetEntryNoFollow("/d/lnk")
	require.NoError(t, err)
	require.Equal(t, "g.txt", lnk.SymlinkTarget)
	require.NoError(t, second.Check("/", &snapshot.CheckOptions{}))
}

// The importer keeps reading the xattr slice after sending the file record
// (fs importer pattern). Sorting that slice in place under it made it emit
// some names twice and others never: every xattr must make it into the
// snapshot, on a first backup and on a cached one. Run with -race to also
// catch the unsynchronized access itself.
func TestBackupKeepsAllXattrsWhileImporterReadsSlice(t *testing.T) {
	const nfiles = 64
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	var opens atomic.Int32

	unsorted := func() []string {
		names := make([]string, 0, 12)
		for c := 'l'; c >= 'a'; c-- {
			names = append(names, fmt.Sprintf("user.%c%c", c, c))
		}
		return names
	}
	slicesPerFile := make([][]string, nfiles)
	for i := range slicesPerFile {
		slicesPerFile[i] = unsorted()
	}
	tree := func(ch chan<- *connectors.Record) {
		ch <- dedupDir("/", "/")
		ch <- dedupDir("/d", "d")
		for i, names := range slicesPerFile {
			emitFileWithXattrs(ch, fmt.Sprintf("/d/f%02d", i), fmt.Sprintf("content %d", i), names, &opens)
		}
	}

	check := func(snap *snapshot.Snapshot) {
		t.Helper()
		for i := range nfiles {
			requireXattrs(t, snap, fmt.Sprintf("/d/f%02d", i), unsorted())
			require.Equal(t, unsorted(), slicesPerFile[i], "record slice of f%02d must be left untouched", i)
		}
	}

	first := backupOnce(t, repo, "r-1", nil, 0, tree)
	defer first.Close()
	check(first)

	firstFS, err := first.FilesystemWithCache()
	require.NoError(t, err)
	second := backupOnce(t, repo, "r-2", firstFS, 0, tree)
	defer second.Close()
	check(second)
	require.Equal(t, int32(nfiles), opens.Load(), "second backup must be served from the VFS cache")
}
