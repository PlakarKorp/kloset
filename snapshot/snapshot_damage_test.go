package snapshot_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/encryption/keypair"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/repository/state"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	"github.com/PlakarKorp/kloset/snapshot/header"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// covDamageSnapshot builds, in a one-blob-per-packfile repository, a small
// tree with files, a symlink, an xattr and a recorded error, so every index
// of the snapshot has content.
func covDamageSnapshot(t *testing.T) (*repository.Repository, *snapshot.Snapshot) {
	t.Helper()
	repo := covOnePackfilePerBlob(t)
	return repo, covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		for i := range 5 {
			covWriteFile(t, w, fmt.Sprintf("/d%d/f.txt", i), fmt.Sprintf("text file number %d", i))
		}
		require.NoError(t, w.Symlink("f.txt", "/d0/link", objects.FileInfo{Lmode: 0777}))
		require.NoError(t, w.Setxattr("/d0/f.txt", "user.k", objects.AttributeExtended, strings.NewReader("v")))
		require.ErrorIs(t, w.Fail("/d1/gone", os.ErrPermission), os.ErrPermission)
	})
}

func covErrorsContain(t *testing.T, errs []error, want string) {
	t.Helper()
	for _, err := range errs {
		if strings.Contains(err.Error(), want) {
			return
		}
	}
	require.Failf(t, "missing error", "no %q among %v", want, errs)
}

// A snapshot carrying an index this version does not know is refused rather
// than half listed.
func TestListPackfilesUnknownIndex(t *testing.T) {
	t.Parallel()
	_, snap := covDamageSnapshot(t)
	snap.Header.Sources[0].Indexes = append(snap.Header.Sources[0].Indexes,
		header.Index{Name: "from-the-future", Type: "btree"})

	_, err := snap.ListPackfiles()
	require.ErrorContains(t, err, "from-the-future")
}

// Stopping the iteration at any point must be honored: a range-over-func
// iterator that yields after being told to stop panics.
func TestListPackfilesStopAnywhere(t *testing.T) {
	t.Parallel()
	kp, err := keypair.Generate()
	require.NoError(t, err)

	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	repo.AppContext().Keypair = kp
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		b.Header.Identity.Identifier = uuid.New()
		b.Header.Identity.PublicKey = kp.PublicKey
		covWriteFile(t, w, "/d/f.txt", "some text")
		require.NoError(t, w.Setxattr("/d/f.txt", "user.k", objects.AttributeExtended, strings.NewReader("v")))
		require.ErrorIs(t, w.Fail("/d/gone", os.ErrPermission), os.ErrPermission)
	})
	repo.AppContext().Keypair = nil

	seen, errs := listPackfiles(t, snap)
	require.Empty(t, errs)
	total := 0
	for _, n := range seen {
		total += n
	}

	for stop := 1; stop <= total; stop++ {
		it, err := snap.ListPackfiles()
		require.NoError(t, err)
		n := 0
		for _, err := range it {
			require.NoError(t, err)
			if n++; n == stop {
				break
			}
		}
		require.Equal(t, stop, n)
	}
}

// Each lost index root is reported by its accessor and by ListPackfiles.
func TestIndexRootsMissing(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		root func(*snapshot.Snapshot) (objects.MAC, bool)
		get  func(*snapshot.Snapshot) error
	}{
		{"content-type", (*snapshot.Snapshot).ContentTypeIdxRoot, func(s *snapshot.Snapshot) error { _, err := s.ContentTypeIdx(); return err }},
		{"summary", (*snapshot.Snapshot).SummaryIdxRoot, func(s *snapshot.Snapshot) error { _, err := s.SummaryIdx(); return err }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, snap := covDamageSnapshot(t)
			root, ok := tc.root(snap)
			require.True(t, ok)
			require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_BTREE_ROOT, root)))

			snap = reload(t, repo, snap)
			require.Error(t, tc.get(snap))

			_, errs := listPackfiles(t, snap)
			covErrorsContain(t, errs, "Failed to deserialize root entry")
		})
	}
}

// Without its dirpack index the filesystem of a snapshot cannot be opened.
func TestDirpackRootMissing(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	root, ok := snap.DirPackRoot()
	require.True(t, ok)
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_BTREE_ROOT, root)))

	snap = reload(t, repo, snap)
	_, err := snap.DirPack()
	require.Error(t, err)
	_, err = snap.Filesystem()
	require.Error(t, err)
	_, err = snap.FilesystemWithCache()
	require.Error(t, err)
	it, err := snap.ListPackfiles()
	require.NoError(t, err)
	var err2 error
	for _, err := range it {
		if err != nil {
			err2 = err
			break
		}
	}

	require.Error(t, err2)
}

// Lost nodes of the error, xattr, content-type and summary trees are each
// reported as an incomplete walk.
func TestListPackfilesMissingTreeNodes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		rtype resources.Type
		nodes func(*testing.T, *snapshot.Snapshot) []objects.MAC
		err   string
	}{
		{
			name:  "errors",
			rtype: resources.RT_ERROR_NODE,
			nodes: func(t *testing.T, s *snapshot.Snapshot) []objects.MAC {
				fs, err := s.Filesystem()
				require.NoError(t, err)
				var out []objects.MAC
				it := fs.IterErrorNodes()
				for it.Next() {
					mac, _ := it.Current()
					out = append(out, mac)
				}
				require.NoError(t, it.Err())
				return out
			},
			err: "failed to walk the error tree",
		},
		{
			name:  "xattrs",
			rtype: resources.RT_XATTR_NODE,
			nodes: func(t *testing.T, s *snapshot.Snapshot) []objects.MAC {
				fs, err := s.Filesystem()
				require.NoError(t, err)
				var out []objects.MAC
				it := fs.XattrNodes()
				for it.Next() {
					mac, _ := it.Current()
					out = append(out, mac)
				}
				require.NoError(t, it.Err())
				return out
			},
			err: "failed to walk the xattr tree",
		},
		{
			name:  "content-type",
			rtype: resources.RT_BTREE_NODE,
			nodes: func(t *testing.T, s *snapshot.Snapshot) []objects.MAC {
				tree, err := s.ContentTypeIdx()
				require.NoError(t, err)
				var out []objects.MAC
				it := tree.IterDFS()
				for it.Next() {
					mac, _ := it.Current()
					out = append(out, mac)
				}
				require.NoError(t, it.Err())
				return out
			},
			err: "failed to walk the content-type tree",
		},
		{
			name:  "summary",
			rtype: resources.RT_BTREE_NODE,
			nodes: func(t *testing.T, s *snapshot.Snapshot) []objects.MAC {
				tree, err := s.SummaryIdx()
				require.NoError(t, err)
				var out []objects.MAC
				it := tree.IterDFS()
				for it.Next() {
					mac, _ := it.Current()
					out = append(out, mac)
				}
				require.NoError(t, it.Err())
				return out
			},
			err: "failed to walk the summary tree",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, snap := covDamageSnapshot(t)
			nodes := tc.nodes(t, snap)
			require.NotEmpty(t, nodes)
			// with a single node the root itself is gone; otherwise
			// drop the last leaf.
			require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, tc.rtype, nodes[len(nodes)-1])))

			snap = reload(t, repo, snap)
			_, errs := listPackfiles(t, snap)
			covErrorsContain(t, errs, tc.err)
		})
	}
}

// A vfs entry that cannot be fetched is reported by ListPackfiles, and by a
// content-type search that would have returned it.
func TestMissingVFSEntry(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	e, err := fs.GetEntry("/d3/f.txt")
	require.NoError(t, err)
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_VFS_ENTRY, e.MAC)))

	snap = reload(t, repo, snap)
	_, errs := listPackfiles(t, snap)
	covErrorsContain(t, errs, "failed to resolve vfs entry")

	it := snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true, Mimes: []string{"text/plain"}})
	var searchErr error
	for _, err := range it {
		if err != nil {
			searchErr = err
		}
	}
	require.Error(t, searchErr)
}

// A lost node of the content-type index fails a search by mime type instead
// of returning a partial result as if it were complete.
func TestSearchMimesMissingIndexNode(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	tree, err := snap.ContentTypeIdx()
	require.NoError(t, err)
	var nodes []objects.MAC
	iter := tree.IterDFS()
	for iter.Next() {
		mac, _ := iter.Current()
		nodes = append(nodes, mac)
	}
	require.NoError(t, iter.Err())
	for _, n := range nodes {
		require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_BTREE_NODE, n)))
	}

	snap = reload(t, repo, snap)
	it := snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true, Mimes: []string{"text/plain"}})
	var searchErr error
	for _, err := range it {
		if err != nil {
			searchErr = err
		}
	}
	require.Error(t, searchErr)
}

// A mime search honors cancellation and an early stop by the consumer.
func TestSearchMimesCancelAndStop(t *testing.T) {
	t.Parallel()
	_, snap := covDamageSnapshot(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	it := snap.Search(ctx, &snapshot.SearchOpts{Recursive: true, Mimes: []string{"text/plain"}})
	var gotErr error
	for _, err := range it {
		gotErr = err
	}
	require.ErrorIs(t, gotErr, context.Canceled)

	it = snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true, Mimes: []string{"text/plain"}})
	n := 0
	for _, err := range it {
		require.NoError(t, err)
		n++
		break
	}
	require.Equal(t, 1, n)
}

// GetSnapshot reads through to the repository when the cache misses or holds
// garbage, and repopulates it.
func TestGetSnapshotCacheMissAndGarbage(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	id := snap.Header.Identifier

	cache, err := repo.AppContext().GetCache().Repository(repo.Configuration().RepositoryID)
	require.NoError(t, err)

	require.NoError(t, cache.DelSnapshot(id))
	hdr, cached, err := snapshot.GetSnapshot(repo, id)
	require.NoError(t, err)
	require.False(t, cached)
	require.Equal(t, id, hdr.Identifier)

	hdr, cached, err = snapshot.GetSnapshot(repo, id)
	require.NoError(t, err)
	require.True(t, cached)
	require.Equal(t, id, hdr.Identifier)

	require.NoError(t, cache.PutSnapshot(id, []byte("not a header")))
	hdr, cached, err = snapshot.GetSnapshot(repo, id)
	require.NoError(t, err)
	require.False(t, cached)
	require.Equal(t, id, hdr.Identifier)
}

// covSwapHeader overwrites the stored header of snapshot to with the one of
// snapshot from, in place in its packfile, as someone with write access to
// the store and no key could. Each blob is encoded on its own, so the moved
// bytes still decode.
func covSwapHeader(t *testing.T, repo *repository.Repository, from, to objects.MAC) {
	t.Helper()

	locs := make(map[objects.MAC]state.Location)
	for de, err := range repo.ListBlobs(resources.RT_SNAPSHOT) {
		require.NoError(t, err)
		locs[de.Blob] = de.Location
	}
	require.Contains(t, locs, from)
	require.Contains(t, locs, to)
	require.Equal(t, locs[from].Length, locs[to].Length)

	ctx := context.Background()
	store := repo.Store()
	read := func(packfile objects.MAC) []byte {
		rd, err := store.Get(ctx, storage.StorageResourcePackfile, 0, packfile, nil)
		require.NoError(t, err)
		defer rd.Close()
		raw, err := io.ReadAll(rd)
		require.NoError(t, err)
		return raw
	}
	blob := func(raw []byte, loc state.Location) []byte {
		return raw[uint64(storage.STORAGE_HEADER_SIZE)+loc.Offset:][:loc.Length]
	}

	raw := read(locs[to].Packfile)
	copy(blob(raw, locs[to]), blob(read(locs[from].Packfile), locs[from]))

	require.NoError(t, store.Delete(ctx, storage.StorageResourcePackfile, 0, locs[to].Packfile))
	_, err := store.Put(ctx, storage.StorageResourcePackfile, 0, locs[to].Packfile, bytes.NewReader(raw))
	require.NoError(t, err)
}

// A header is stored under the snapshot identifier, not under its own MAC:
// the one of another snapshot, found in the store or in the cache, must not
// be loaded in its place.
func TestLoadRejectsHeaderOfAnotherSnapshot(t *testing.T) {
	t.Parallel()
	passphrase := []byte("secret")
	for name, pass := range map[string]*[]byte{"plaintext": nil, "encrypted": &passphrase} {
		t.Run(name, func(t *testing.T) {
			repo := ptesting.GenerateRepository(t, nil, nil, pass)
			files := []ptesting.MockFile{ptesting.NewMockDir("/")}
			a := ptesting.GenerateSnapshot(t, repo, files).Header.Identifier
			b := ptesting.GenerateSnapshot(t, repo, files).Header.Identifier
			require.NotEqual(t, a, b)

			cache, err := repo.AppContext().GetCache().Repository(repo.Configuration().RepositoryID)
			require.NoError(t, err)
			hdrA, err := cache.GetSnapshot(a)
			require.NoError(t, err)
			require.NotNil(t, hdrA)

			requireNotCached := func(t *testing.T) {
				t.Helper()
				cached, err := cache.GetSnapshot(b)
				require.NoError(t, err)
				require.Nil(t, cached, "the header of another snapshot is cached")
			}

			// the steps share the repository and run in order: the store is
			// untouched until covSwapHeader.
			t.Run("untouched", func(t *testing.T) {
				for _, id := range []objects.MAC{a, b} {
					require.NoError(t, cache.DelSnapshot(id))
					snap, err := snapshot.Load(repo, id)
					require.NoError(t, err)
					require.Equal(t, id, snap.Header.Identifier)
				}
			})

			// the store still holds the right header: it is served, and
			// replaces the cached one.
			t.Run("cache", func(t *testing.T) {
				require.NoError(t, cache.PutSnapshot(b, hdrA))

				hdr, cached, err := snapshot.GetSnapshot(repo, b)
				require.NoError(t, err)
				require.False(t, cached)
				require.Equal(t, b, hdr.Identifier)

				hdr, cached, err = snapshot.GetSnapshot(repo, b)
				require.NoError(t, err)
				require.True(t, cached)
				require.Equal(t, b, hdr.Identifier)
			})

			covSwapHeader(t, repo, a, b)

			t.Run("store, cold cache", func(t *testing.T) {
				require.NoError(t, cache.DelSnapshot(b))

				_, err := snapshot.Load(repo, b)
				require.ErrorIs(t, err, repository.ErrBlobCorrupted)
				requireNotCached(t)

				snap, err := snapshot.Load(repo, a)
				require.NoError(t, err)
				require.Equal(t, a, snap.Header.Identifier)
			})

			t.Run("store and cache", func(t *testing.T) {
				require.NoError(t, cache.PutSnapshot(b, hdrA))

				_, err := snapshot.Load(repo, b)
				require.ErrorIs(t, err, repository.ErrBlobCorrupted)
				requireNotCached(t)
			})
		})
	}
}

// Dup makes an independent, loadable copy of a snapshot.
func TestDupIsLoadableCopy(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)

	dup, err := snap.Dup(&snapshot.BuilderOptions{Name: "dup", NoCheckpoint: true})
	require.NoError(t, err)
	require.NotEqual(t, snap.Header.Identifier, dup.Header.Identifier)
	require.NoError(t, repo.RebuildState())

	dup = covLoad(t, repo, dup.Header.Identifier)
	fs, err := dup.Filesystem()
	require.NoError(t, err)
	_, err = fs.GetEntry("/d4/f.txt")
	require.NoError(t, err)
}

// A snapshot whose identity claims a signature that was never stored is
// reported by ListPackfiles rather than silently listed as complete.
func TestListPackfilesMissingSignature(t *testing.T) {
	t.Parallel()
	_, snap := covDamageSnapshot(t)
	snap.Header.Identity.Identifier = uuid.New()

	_, errs := listPackfiles(t, snap)
	covErrorsContain(t, errs, "Could not find packfile")
}

// Without its VFS root, the filesystem of a snapshot cannot be opened and an
// export fails up front.
func TestVFSRootMissing(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	root := snap.Header.GetSource(0).VFS.Root
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_VFS_BTREE, root)))

	snap = reload(t, repo, snap)
	_, err := snap.Filesystem()
	require.Error(t, err)
	snap = reload(t, repo, snap)
	_, err = snap.FilesystemWithCache()
	require.Error(t, err)
	snap = reload(t, repo, snap)
	require.Error(t, snap.Export(newCovExporter(0), "/", &snapshot.ExportOptions{}))
	snap = reload(t, repo, snap)
	it := snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true})
	require.NotNil(t, it)
	for _, err := range it {
		require.Error(t, err)
	}
}

// A search by mime type on a snapshot whose content-type index is lost fails.
func TestSearchMimesMissingIndexRoot(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	root, ok := snap.ContentTypeIdxRoot()
	require.True(t, ok)
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_BTREE_ROOT, root)))

	snap = reload(t, repo, snap)
	it := snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true, Mimes: []string{"text/plain"}})
	require.NotNil(t, it)
	for _, err := range it {
		require.Error(t, err)
	}

	it = snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true})
	require.NotNil(t, it)
	for _, err := range it {
		require.NoError(t, err)
	}
}

// Snapshots made before the optional indexes existed still open, search (by
// walking instead of using the content-type index) and list their packfiles.
func TestSnapshotWithoutIndexes(t *testing.T) {
	t.Parallel()
	_, snap := covDamageSnapshot(t)
	snap.Header.Sources[0].Indexes = nil

	for _, get := range []func() (any, error){
		func() (any, error) { return snap.ContentTypeIdx() },
		func() (any, error) { return snap.DirPack() },
		func() (any, error) { return snap.SummaryIdx() },
	} {
		idx, err := get()
		require.NoError(t, err)
		require.Nil(t, idx)
	}

	require.Equal(t, "text file number 2", covReadFile(t, snap, "/d2/f.txt"))

	it := snap.Search(context.Background(), &snapshot.SearchOpts{Recursive: true, Mimes: []string{"text/plain"}})
	var found []string
	for e, err := range it {
		require.NoError(t, err)
		found = append(found, e.Path())
	}
	require.Len(t, found, 5)

	_, errs := listPackfiles(t, snap)
	require.Empty(t, errs)
}

// LogicalSize counts what it can load and skips a snapshot whose header is
// gone instead of failing.
func TestLogicalSizeSkipsUnloadable(t *testing.T) {
	t.Parallel()
	repo := covOnePackfilePerBlob(t)
	keep := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		covWriteFile(t, w, "/kept", "12345")
	})
	lost := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		covWriteFile(t, w, "/lost", "1234567890")
	})

	n, size, err := snapshot.LogicalSize(repo)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, int64(15), size)

	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_SNAPSHOT, lost.Header.Identifier)))
	cache, err := repo.AppContext().GetCache().Repository(repo.Configuration().RepositoryID)
	require.NoError(t, err)
	require.NoError(t, cache.DelSnapshot(lost.Header.Identifier))

	n, size, err = snapshot.LogicalSize(repo)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, int64(keep.Header.GetSource(0).Summary.Below.Size+keep.Header.GetSource(0).Summary.Directory.Size), size)
}

func covCutPackfile(t *testing.T, repo *repository.Repository, rtype resources.Type, mac objects.MAC, left func(state.Location) uint64) {
	t.Helper()

	var loc state.Location
	for de, err := range repo.ListBlobs(rtype) {
		require.NoError(t, err)
		if de.Blob == mac {
			loc = de.Location
		}
	}
	require.NotZero(t, loc.Length)

	store := repo.Store()
	rd, err := store.Get(t.Context(), storage.StorageResourcePackfile, 0, loc.Packfile, nil)
	require.NoError(t, err)
	raw, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.NoError(t, rd.Close())

	require.NoError(t, repo.DeletePackfile(loc.Packfile))
	_, err = store.Put(t.Context(), storage.StorageResourcePackfile, 0, loc.Packfile, bytes.NewReader(raw[:left(loc)]))
	require.NoError(t, err)
}

func covCutBefore(state.Location) uint64 {
	return uint64(storage.STORAGE_HEADER_SIZE)
}

func covCutThrough(loc state.Location) uint64 {
	return uint64(storage.STORAGE_HEADER_SIZE) + loc.Offset + uint64(loc.Length)/2
}

func covRequireShortRead(t *testing.T, err error) {
	t.Helper()
	require.ErrorIs(t, err, repository.ErrShortRead)
	require.NotErrorIs(t, err, io.EOF)
	require.NotErrorIs(t, err, io.ErrUnexpectedEOF)
}

func covSynchronize(t *testing.T, src *snapshot.Snapshot) (*repository.Repository, error) {
	t.Helper()

	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	dst, err := snapshot.Create(repo, repository.DefaultType, "", src.Header.Identifier,
		&snapshot.BuilderOptions{Name: "sync", NoCheckpoint: true})
	require.NoError(t, err)

	err = src.Synchronize(dst)
	require.NoError(t, dst.Close())
	require.NoError(t, repo.RebuildState())
	return repo, err
}

func TestCutPackfileIsNotAnEndOfStream(t *testing.T) {
	t.Parallel()

	cuts := []struct {
		name string
		left func(state.Location) uint64
	}{
		{"before the blob", covCutBefore},
		{"through the blob", covCutThrough},
	}
	for _, cut := range cuts {
		t.Run("file content/"+cut.name, func(t *testing.T) {
			repo, snap := covDamageSnapshot(t)
			_, obj := covEntry(t, snap, "/d2/f.txt")
			require.Len(t, obj.Chunks, 1)
			covCutPackfile(t, repo, resources.RT_CHUNK, obj.Chunks[0].ContentMAC, cut.left)

			fs, err := reload(t, repo, snap).Filesystem()
			require.NoError(t, err)
			f, err := fs.Open("/d2/f.txt")
			require.NoError(t, err)
			defer f.Close()

			n, err := f.(io.ReaderAt).ReadAt(make([]byte, 4), 0)
			covRequireShortRead(t, err)
			require.Zero(t, n)

			data, err := io.ReadAll(f)
			covRequireShortRead(t, err)
			require.Empty(t, data)
		})
	}

	t.Run("xattr content", func(t *testing.T) {
		repo, snap := covDamageSnapshot(t)
		fs, err := snap.Filesystem()
		require.NoError(t, err)
		_, _, xattrs := fs.BTrees()
		it, err := xattrs.ScanFrom("/d0/f.txt")
		require.NoError(t, err)
		require.True(t, it.Next())
		_, mac := it.Current()
		xattr, err := fs.ResolveXattr(mac)
		require.NoError(t, err)
		require.Len(t, xattr.ResolvedObject.Chunks, 1)
		covCutPackfile(t, repo, resources.RT_CHUNK, xattr.ResolvedObject.Chunks[0].ContentMAC, covCutBefore)

		fs, err = reload(t, repo, snap).Filesystem()
		require.NoError(t, err)
		e, err := fs.GetEntry("/d0/f.txt")
		require.NoError(t, err)
		rd, err := e.Xattr(fs, "user.k")
		require.NoError(t, err)

		data, err := io.ReadAll(rd)
		covRequireShortRead(t, err)
		require.Empty(t, data)
	})

	t.Run("file object", func(t *testing.T) {
		repo, snap := covDamageSnapshot(t)
		objMAC, _ := covEntry(t, snap, "/d2/f.txt")
		covCutPackfile(t, repo, resources.RT_OBJECT, objMAC, covCutBefore)

		// Synchronize counts the failed paths, it does not wrap their errors
		dst, err := covSynchronize(t, reload(t, repo, snap))
		require.Error(t, err)
		_, err = snapshot.Load(dst, snap.Header.Identifier)
		require.ErrorIs(t, err, snapshot.ErrNotFound)
	})

	t.Run("directory listing", func(t *testing.T) {
		repo, snap := covDamageSnapshot(t)
		dirpack, err := snap.DirPack()
		require.NoError(t, err)
		objMAC, found, err := dirpack.Find("/d2")
		require.NoError(t, err)
		require.True(t, found)
		obj, err := snap.LookupObject(objMAC)
		require.NoError(t, err)
		require.Len(t, obj.Chunks, 1)
		covCutPackfile(t, repo, resources.RT_CHUNK, obj.Chunks[0].ContentMAC, covCutBefore)

		snap = reload(t, repo, snap)
		fs, err := snap.Filesystem()
		require.NoError(t, err)
		_, err = fs.ReadDir("/d2")
		covRequireShortRead(t, err)

		for _, fast := range []bool{false, true} {
			covRequireShortRead(t, covLoad(t, repo, snap.Header.Identifier).Check("/", &snapshot.CheckOptions{FastCheck: fast}))
		}

		dst, err := covSynchronize(t, snap)
		covRequireShortRead(t, err)
		_, err = snapshot.Load(dst, snap.Header.Identifier)
		require.ErrorIs(t, err, snapshot.ErrNotFound)
	})
}

// Control for TestCutPackfileIsNotAnEndOfStream.
func TestIntactSnapshotChecksAndSynchronizes(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)

	for _, fast := range []bool{false, true} {
		require.NoError(t, covLoad(t, repo, snap.Header.Identifier).Check("/", &snapshot.CheckOptions{FastCheck: fast}))
	}

	dst, err := covSynchronize(t, snap)
	require.NoError(t, err)

	copied := covLoad(t, dst, snap.Header.Identifier)
	require.NoError(t, copied.Check("/", &snapshot.CheckOptions{}))
	fs, err := copied.Filesystem()
	require.NoError(t, err)
	for i := range 5 {
		f, err := fs.Open(fmt.Sprintf("/d%d/f.txt", i))
		require.NoError(t, err)
		data, err := io.ReadAll(f)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		require.Equal(t, fmt.Sprintf("text file number %d", i), string(data))
	}
}

// An export that cannot reach part of the tree must make it known: either by
// failing or by reporting the paths it could not restore.
func TestExportReportsUnreachableSubtree(t *testing.T) {
	t.Parallel()
	repo, snap := covDamageSnapshot(t)
	dirpack, err := snap.DirPack()
	require.NoError(t, err)

	var objs []objects.MAC
	it := dirpack.IterDFS()
	for it.Next() {
		_, node := it.Current()
		objs = append(objs, node.Values...)
	}
	require.NoError(t, it.Err())
	require.NotEmpty(t, objs)
	// lose the packed listing of one directory
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_OBJECT, objs[len(objs)-1])))

	snap = reload(t, repo, snap)
	tally, wait := listen(snap.AppContext().Events())
	exp := newCovExporter(0)
	err = snap.Export(exp, "/", &snapshot.ExportOptions{})
	snap.AppContext().Events().Close()
	wait()

	require.Less(t, len(exp.files), 5, "a directory listing was lost, not every file can be restored")
	require.True(t, err != nil || tally()["path.error"] > 0,
		"incomplete export reported neither an error nor a path error")
}
