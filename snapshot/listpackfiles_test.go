package snapshot_test

import (
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// generateListPackfilesSnapshot builds a tree with every blob in its own
// packfile, so that each packfile yielded by ListPackfiles stands for exactly
// one blob. It holds more than two batches of vfs entries and more than one
// batch of directories, each with a remainder, to go through every flush.
func generateListPackfilesSnapshot(t *testing.T) (*repository.Repository, *snapshot.Snapshot) {
	t.Helper()

	files := []ptesting.MockFile{ptesting.NewMockDir("/")}
	for d := range 1100 {
		dir := fmt.Sprintf("/dir%04d", d)
		// no blob is shared: contents are unique, and so are directory
		// summaries since every file has its own size.
		files = append(files,
			ptesting.NewMockDir(dir),
			ptesting.NewMockFile(dir+"/file", 0644, dir+strings.Repeat("x", d)))
	}

	repo := ptesting.GenerateRepositoryWithConfig(t, nil, nil, nil, func(c *storage.Configuration) {
		c.Packfile.MaxSize = 1
		// keeps the per packfile padding small
		c.Chunking.MinSize = 1024
	})
	return repo, ptesting.GenerateSnapshot(t, repo, files)
}

// listPackfiles walks the whole listing, carrying on after errors.
func listPackfiles(t *testing.T, snap *snapshot.Snapshot) (map[objects.MAC]int, []error) {
	t.Helper()

	it, err := snap.ListPackfiles()
	require.NoError(t, err)

	seen := make(map[objects.MAC]int)
	var errs []error
	for pf, err := range it {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		seen[pf]++
	}
	return seen, errs
}

func allPackfiles(t *testing.T, repo *repository.Repository) map[objects.MAC]struct{} {
	t.Helper()
	all := make(map[objects.MAC]struct{})
	for pf, err := range repo.ListPackfiles() {
		require.NoError(t, err)
		all[pf] = struct{}{}
	}
	return all
}

func packfileOf(t *testing.T, repo *repository.Repository, rtype resources.Type, mac objects.MAC) objects.MAC {
	t.Helper()

	pf, found, err := repo.GetPackfileForBlob(rtype, mac)
	require.NoError(t, err)
	require.True(t, found)
	return pf
}

// reload drops the caches of snap, so that nothing it already read can hide a
// packfile deleted afterwards.
func reload(t *testing.T, repo *repository.Repository, snap *snapshot.Snapshot) *snapshot.Snapshot {
	t.Helper()

	id := snap.Header.Identifier
	snap.Close()

	snap, err := snapshot.Load(repo, id)
	require.NoError(t, err)
	t.Cleanup(func() { snap.Close() })
	return snap
}

// A single snapshot reaches every packfile of its repository, each exactly
// once: one blob missed or fetched again would show.
func TestListPackfilesReachesEveryBlobOnce(t *testing.T) {
	repo, snap := generateListPackfilesSnapshot(t)
	defer snap.Close()

	seen, errs := listPackfiles(t, snap)
	require.Empty(t, errs)

	all := allPackfiles(t, repo)
	require.Len(t, seen, len(all))
	for pf := range all {
		require.Equal(t, 1, seen[pf], "packfile %x", pf)
	}
}

// onePackfilePerBlob makes a repository where every blob lands in its own
// packfile, so deleting one packfile loses exactly one blob.
func onePackfilePerBlob(t *testing.T) *repository.Repository {
	t.Helper()
	return ptesting.GenerateRepositoryWithConfig(t, nil, nil, nil, func(c *storage.Configuration) {
		c.Packfile.MaxSize = 1
	})
}

// generateXattrSnapshot builds one file with n xattrs, every blob in its own
// packfile, and returns the xattrs by the MAC of their entry.
func generateXattrSnapshot(t *testing.T, n int) (*repository.Repository, *snapshot.Snapshot, map[objects.MAC]*vfs.Xattr) {
	t.Helper()

	const content = "the content of the file"
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("user.k%04d", i)
	}

	repo := onePackfilePerBlob(t)
	snap := ptesting.GenerateSnapshot(t, repo, nil, ptesting.WithGenerator(func(ch chan<- *connectors.Record) {
		ch <- connectors.NewRecord("/", "", objects.FileInfo{Lname: "/", Lmode: os.ModeDir | 0755}, nil, nil)
		ch <- connectors.NewRecord("/f.txt", "", objects.FileInfo{
			Lname: "f.txt", Lmode: 0644, Lsize: int64(len(content)),
		}, names, func() (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(content)), nil
		})
		for i, name := range names {
			ch <- connectors.NewXattr("/f.txt", name, objects.AttributeExtended, func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(fmt.Sprintf("the value of attribute %04d", i))), nil
			})
		}
	}))
	t.Cleanup(func() { snap.Close() })

	fs, err := snap.Filesystem()
	require.NoError(t, err)

	xattrs := make(map[objects.MAC]*vfs.Xattr)
	it := fs.XattrNodes()
	for it.Next() {
		_, node := it.Current()
		for _, entry := range node.Values {
			xattrs[entry], err = fs.ResolveXattr(entry)
			require.NoError(t, err)
		}
	}
	require.NoError(t, it.Err())
	require.Len(t, xattrs, n)
	return repo, snap, xattrs
}

// The object and chunks of an xattr value are listed, or maintenance deletes them.
func TestListPackfilesReachesXattrValues(t *testing.T) {
	// more than one batch of xattr entries, with a remainder
	repo, snap, _ := generateXattrSnapshot(t, 1100)

	seen, errs := listPackfiles(t, snap)
	require.Empty(t, errs)

	all := allPackfiles(t, repo)
	require.Len(t, seen, len(all))
	for pf := range all {
		require.Equal(t, 1, seen[pf], "packfile %x", pf)
	}
}

// An xattr entry that does not decode is reported, a msgpack nil included.
func TestListPackfilesUndecodableXattrEntry(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{"garbage", []byte("not msgpack")},
		{"nil", []byte{0xc0}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := onePackfilePerBlob(t)
			builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "test_backup"})
			require.NoError(t, err)

			rw := snapshot.RepositoryWriter(builder)
			put := func(rtype resources.Type, data []byte) objects.MAC {
				mac := rw.ComputeMAC(data)
				require.NoError(t, rw.PutBlob(rtype, mac, data, true))
				return mac
			}

			entry := put(resources.RT_XATTR_ENTRY, tc.payload)
			node, err := msgpack.Marshal(&btree.Node[string, objects.MAC, objects.MAC]{
				Keys:   []string{"/f.txtuser.k:"},
				Values: []objects.MAC{entry},
			})
			require.NoError(t, err)
			tree, err := msgpack.Marshal(&btree.BTree[string, objects.MAC, objects.MAC]{
				Order: 50,
				Root:  put(resources.RT_XATTR_NODE, node),
			})
			require.NoError(t, err)
			root := put(resources.RT_XATTR_BTREE, tree)

			imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{},
				"mock", map[string]string{"location": "mock://place"})
			require.NoError(t, err)
			imp.(*ptesting.MockImporter).SetFiles([]ptesting.MockFile{
				ptesting.NewMockDir("/"),
				ptesting.NewMockFile("/f.txt", 0644, "the content of the file"),
			})
			src, err := snapshot.NewSource(repo.AppContext(), imp)
			require.NoError(t, err)
			require.NoError(t, builder.Backup(src))
			require.NoError(t, builder.Commit())
			require.NoError(t, builder.Close())
			require.NoError(t, repo.RebuildState())

			snap, err := snapshot.Load(repo, builder.Header.Identifier)
			require.NoError(t, err)
			defer snap.Close()

			// the backup wrote an empty xattr tree: read the crafted one
			snap.Header.Sources[0].VFS.Xattrs = root

			_, errs := listPackfiles(t, snap)

			require.Len(t, errs, 1)
			require.ErrorContains(t, errs[0], "failed to decode xattr entry")
			require.ErrorContains(t, errs[0], fmt.Sprintf("%x", entry))
		})
	}
}

func TestListPackfilesMissingXattrValue(t *testing.T) {
	tests := []struct {
		name  string
		rtype resources.Type
		blob  func(entry objects.MAC, xattr *vfs.Xattr) objects.MAC
		err   string
	}{
		{
			name:  "entry",
			rtype: resources.RT_XATTR_ENTRY,
			blob:  func(entry objects.MAC, _ *vfs.Xattr) objects.MAC { return entry },
			err:   "failed to resolve xattr entry",
		},
		{
			name:  "object",
			rtype: resources.RT_OBJECT,
			blob:  func(_ objects.MAC, xattr *vfs.Xattr) objects.MAC { return xattr.Object },
			err:   "failed to resolve object",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, snap, xattrs := generateXattrSnapshot(t, 1)
			var lost objects.MAC
			for entry, xattr := range xattrs {
				lost = tc.blob(entry, xattr)
			}
			require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, tc.rtype, lost)))

			snap = reload(t, repo, snap)
			_, errs := listPackfiles(t, snap)

			require.Len(t, errs, 1)
			require.ErrorContains(t, errs[0], tc.err)
			require.ErrorContains(t, errs[0], fmt.Sprintf("%x", lost))
		})
	}
}

// An object that cannot be fetched is reported, and the listing carries on
// with everything else.
func TestListPackfilesMissingObject(t *testing.T) {
	repo, snap := generateListPackfilesSnapshot(t)

	fs, err := snap.Filesystem()
	require.NoError(t, err)

	entry, err := fs.GetEntry("/dir0500/file")
	require.NoError(t, err)
	require.NotNil(t, entry.ResolvedObject)

	// the object stays located through the state, only its chunks become
	// unreachable once its packfile is gone.
	unreachable := make(map[objects.MAC]struct{})
	for _, chunk := range entry.ResolvedObject.Chunks {
		unreachable[packfileOf(t, repo, resources.RT_CHUNK, chunk.ContentMAC)] = struct{}{}
	}
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_OBJECT, entry.Object)))

	snap = reload(t, repo, snap)
	seen, errs := listPackfiles(t, snap)

	require.Len(t, errs, 1)
	require.ErrorContains(t, errs[0], fmt.Sprintf("%x", entry.Object))

	for pf := range allPackfiles(t, repo) {
		if _, ok := unreachable[pf]; ok {
			require.NotContains(t, seen, pf)
		} else {
			require.Contains(t, seen, pf)
		}
	}
}

// A btree node that cannot be fetched must be reported, not end the walk as if
// the tree was complete.
func TestListPackfilesMissingNode(t *testing.T) {
	tests := []struct {
		name  string
		rtype resources.Type
		nodes func(*testing.T, *snapshot.Snapshot) []objects.MAC
		err   string
	}{
		{
			name:  "vfs",
			rtype: resources.RT_VFS_NODE,
			nodes: func(t *testing.T, snap *snapshot.Snapshot) []objects.MAC {
				fs, err := snap.Filesystem()
				require.NoError(t, err)

				var leaves []objects.MAC
				it := fs.IterNodes()
				for it.Next() {
					mac, node := it.Current()
					if len(node.Values) > 0 {
						leaves = append(leaves, mac)
					}
				}
				require.NoError(t, it.Err())
				return leaves
			},
			err: "failed to walk the vfs",
		},
		{
			name:  "dirpack",
			rtype: resources.RT_BTREE_NODE,
			nodes: func(t *testing.T, snap *snapshot.Snapshot) []objects.MAC {
				dirpack, err := snap.DirPack()
				require.NoError(t, err)

				var leaves []objects.MAC
				it := dirpack.IterDFS()
				for it.Next() {
					mac, node := it.Current()
					if len(node.Values) > 0 {
						leaves = append(leaves, mac)
					}
				}
				require.NoError(t, it.Err())
				return leaves
			},
			err: "failed to walk the dirpack tree",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, snap := generateListPackfilesSnapshot(t)

			// the last leaf: the walk fails after having gone through
			// some of the tree.
			leaves := tc.nodes(t, snap)
			require.Greater(t, len(leaves), 1)
			leaf := leaves[len(leaves)-1]
			require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, tc.rtype, leaf)))

			snap = reload(t, repo, snap)
			_, errs := listPackfiles(t, snap)

			require.NotEmpty(t, errs)
			var found bool
			for _, err := range errs {
				if err != nil && strings.Contains(err.Error(), tc.err) {
					found = true
				}
			}
			require.True(t, found, "no %q error among %v", tc.err, errs)
		})
	}
}

// A consumer stopping early ends the listing right away.
func TestListPackfilesEarlyStop(t *testing.T) {
	_, snap := generateListPackfilesSnapshot(t)
	defer snap.Close()

	it, err := snap.ListPackfiles()
	require.NoError(t, err)

	n := 0
	for _, err := range it {
		require.NoError(t, err)
		n++
		if n == 10 {
			break
		}
	}
	require.Equal(t, 10, n)
}
