package snapshot_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

var errCovExport = errors.New("destination refused")

// covExporter collects everything Export hands over, or refuses every
// non-xattr record when failAll is set.
type covExporter struct {
	flags    location.Flags
	failAll  bool
	onRecord func()

	files  map[string]string
	xattrs map[string]string
	links  map[string]string
	dirs   []string
}

func newCovExporter(flags location.Flags) *covExporter {
	return &covExporter{
		flags:  flags,
		files:  map[string]string{},
		xattrs: map[string]string{},
		links:  map[string]string{},
	}
}

func (e *covExporter) Origin() string                  { return "cov" }
func (e *covExporter) Type() string                    { return "cov" }
func (e *covExporter) Root() string                    { return "/" }
func (e *covExporter) Flags() location.Flags           { return e.flags }
func (e *covExporter) Ping(ctx context.Context) error  { return nil }
func (e *covExporter) Close(ctx context.Context) error { return nil }

func (e *covExporter) Export(ctx context.Context, meta map[string]string, records <-chan *connectors.Record, results chan<- *connectors.Result) error {
	defer close(results)
	for record := range records {
		if e.onRecord != nil {
			e.onRecord()
		}
		if record.IsXattr {
			data, err := io.ReadAll(record.Reader)
			if err != nil {
				results <- record.Error(err)
				continue
			}
			e.xattrs[record.Pathname+"#"+record.XattrName] = string(data)
			results <- record.Ok()
			continue
		}
		if e.failAll {
			results <- record.Error(errCovExport)
			continue
		}
		switch {
		case record.FileInfo.IsDir():
			e.dirs = append(e.dirs, record.Pathname)
		case record.Target != "":
			e.links[record.Pathname] = record.Target
		case record.FileInfo.Mode().IsRegular():
			data, err := io.ReadAll(record.Reader)
			if err != nil {
				results <- record.Error(err)
				continue
			}
			e.files[record.Pathname] = string(data)
		}
		results <- record.Ok()
	}
	return nil
}

var covExportTree = map[string]string{
	"/dir/a.txt":     "first file",
	"/dir/sub/b.txt": "second file, a little longer",
	"/top.txt":       "at the top",
}

func covExportSnapshot(t *testing.T) *snapshot.Snapshot {
	t.Helper()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	return covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		for p, content := range covExportTree {
			covWriteFile(t, w, p, content)
		}
		require.NoError(t, w.Symlink("a.txt", "/dir/link", objects.FileInfo{Lmode: 0777}))
		require.NoError(t, w.Setxattr("/dir/a.txt", "user.note", objects.AttributeExtended, strings.NewReader("noted")))
	})
}

// Exporting the whole snapshot, rate limited or not, hands every file over
// with its exact content, along with directories and symlinks.
func TestExportRoundTrip(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)

	for _, rate := range []int64{0, 1 << 30} {
		exp := newCovExporter(0)
		require.NoError(t, snap.Export(exp, "/", &snapshot.ExportOptions{MaxWriteRate: rate}))

		require.Equal(t, covExportTree, exp.files)
		require.Equal(t, map[string]string{"/dir/link": "a.txt"}, exp.links)
		require.Subset(t, exp.dirs, []string{"/", "/dir", "/dir/sub"})
		require.Empty(t, exp.xattrs, "xattrs are only exported on request")
	}
}

// Exporting a subdirectory chroots its content under /.
func TestExportSubdirectoryStripsParent(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)

	exp := newCovExporter(0)
	require.NoError(t, snap.Export(exp, "/dir/sub", &snapshot.ExportOptions{}))
	require.Equal(t, map[string]string{"/b.txt": covExportTree["/dir/sub/b.txt"]}, exp.files)
}

// Exporting a single file at the root yields that file under / plus a root
// directory for the exporter to create.
func TestExportSingleTopLevelFile(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)

	exp := newCovExporter(0)
	require.NoError(t, snap.Export(exp, "/top.txt", &snapshot.ExportOptions{}))
	require.Equal(t, map[string]string{"/top.txt": covExportTree["/top.txt"]}, exp.files)
	require.Contains(t, exp.dirs, "/")
}

// Exporters asking for them receive extended attributes too.
func TestExportXattrsOnRequest(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)

	exp := newCovExporter(location.FLAG_EXPORTXATTR)
	require.NoError(t, snap.Export(exp, "/", &snapshot.ExportOptions{}))
	require.Equal(t, map[string]string{"/dir/a.txt#user.note": "noted"}, exp.xattrs)
	require.Equal(t, covExportTree, exp.files)
}

// Every record the exporter refuses is reported as an error of its kind and
// fails the export.
func TestExportReportsExporterFailures(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)
	tally, wait := listen(snap.AppContext().Events())

	exp := newCovExporter(0)
	exp.failAll = true
	require.ErrorIs(t, snap.Export(exp, "/", &snapshot.ExportOptions{}), snapshot.ErrExportIncomplete)

	snap.AppContext().Events().Close()
	wait()

	seen := tally()
	require.Equal(t, len(covExportTree), seen["file.error"])
	require.Equal(t, 1, seen["symlink.error"])
	require.Equal(t, 3, seen["directory.error"]) // /, /dir, /dir/sub
	require.Equal(t, seen["file.error"]+seen["symlink.error"]+seen["directory.error"], seen["path.error"])
	require.Zero(t, seen["path.ok"])
}

// earlyExporter returns err after its first record and keeps the records channel.
type earlyExporter struct {
	covExporter
	err     error
	records <-chan *connectors.Record
}

func (e *earlyExporter) Export(ctx context.Context, meta map[string]string, records <-chan *connectors.Record, results chan<- *connectors.Result) error {
	defer close(results)
	e.records = records
	results <- (<-records).Ok()
	return e.err
}

// truncatePackfile cuts a packfile one byte into its first blob.
func truncatePackfile(t *testing.T, repo *repository.Repository, pf objects.MAC) {
	t.Helper()

	store := repo.Store()
	rd, err := store.Get(t.Context(), storage.StorageResourcePackfile, 0, pf, nil)
	require.NoError(t, err)
	data, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.NoError(t, rd.Close())

	cut := int(storage.STORAGE_HEADER_SIZE) + 1
	require.Greater(t, len(data), cut)
	_, err = store.Put(t.Context(), storage.StorageResourcePackfile, 0, pf, bytes.NewReader(data[:cut]))
	require.NoError(t, err)
}

// A damaged snapshot exports what it can and still fails.
func TestExportDamagedSnapshot(t *testing.T) {
	t.Parallel()
	all := map[string]string{"/a/kept.txt": "kept", "/b/lost.txt": "lost"}
	kept := map[string]string{"/a/kept.txt": "kept"}

	tests := []struct {
		name    string
		listing string
		chunk   string
		err     error
		files   map[string]string
	}{
		{name: "intact", files: all},
		// without the root listing, what is exported is up to the exporter
		{name: "root listing", listing: "/", err: snapshot.ErrExportIncomplete},
		{name: "directory listing", listing: "/b", err: snapshot.ErrExportIncomplete, files: kept},
		{name: "file chunk", chunk: "/b/lost.txt", err: snapshot.ErrExportIncomplete, files: kept},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := covOnePackfilePerBlob(t)
			snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
				for p, content := range all {
					covWriteFile(t, w, p, content)
				}
			})
			switch {
			case tc.listing != "":
				dirpack, err := snap.DirPack()
				require.NoError(t, err)
				listing, found, err := dirpack.Find(tc.listing)
				require.NoError(t, err)
				require.True(t, found)
				truncatePackfile(t, repo, packfileOf(t, repo, resources.RT_OBJECT, listing))
			case tc.chunk != "":
				_, obj := covEntry(t, snap, tc.chunk)
				truncatePackfile(t, repo, packfileOf(t, repo, resources.RT_CHUNK, obj.Chunks[0].ContentMAC))
			}
			snap = reload(t, repo, snap)

			exp := newCovExporter(0)
			require.ErrorIs(t, snap.Export(exp, "/", &snapshot.ExportOptions{}), tc.err)
			if tc.files != nil {
				require.Equal(t, tc.files, exp.files)
			}
		})
	}
}

// xattrNodes returns the xattr index nodes and their MACs, root first, last leaf last.
func xattrNodes(t *testing.T, snap *snapshot.Snapshot) ([]objects.MAC, []*btree.Node[string, objects.MAC, objects.MAC]) {
	t.Helper()
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	var (
		macs  []objects.MAC
		nodes []*btree.Node[string, objects.MAC, objects.MAC]
	)
	it := fs.XattrNodes()
	for it.Next() {
		mac, node := it.Current()
		macs = append(macs, mac)
		nodes = append(nodes, node)
	}
	require.NoError(t, it.Err())
	return macs, nodes
}

func firstXattr(t *testing.T, snap *snapshot.Snapshot, from string) (objects.MAC, objects.MAC) {
	t.Helper()
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	_, _, xattrs := fs.BTrees()
	it, err := xattrs.ScanFrom(from)
	require.NoError(t, err)
	require.True(t, it.Next())
	_, entry := it.Current()
	x, err := fs.ResolveXattr(entry)
	require.NoError(t, err)
	return entry, x.Object
}

// An xattr that cannot be read fails the export, which still hands over the
// others.
func TestExportFailsOnLostXattr(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		xattrs int
		// the blob to lose, and how many xattrs go with it
		lose func(*testing.T, *snapshot.Snapshot) (resources.Type, objects.MAC, int)
	}{
		{"index root", 2, func(t *testing.T, snap *snapshot.Snapshot) (resources.Type, objects.MAC, int) {
			macs, _ := xattrNodes(t, snap)
			return resources.RT_XATTR_NODE, macs[0], 2
		}},
		// more xattrs than a node holds: the scan fails on its last leaf
		{"index leaf", 60, func(t *testing.T, snap *snapshot.Snapshot) (resources.Type, objects.MAC, int) {
			macs, nodes := xattrNodes(t, snap)
			require.Greater(t, len(nodes), 2)
			leaf := nodes[len(nodes)-1]
			require.Empty(t, leaf.Pointers)
			return resources.RT_XATTR_NODE, macs[len(macs)-1], len(leaf.Keys)
		}},
		{"entry", 2, func(t *testing.T, snap *snapshot.Snapshot) (resources.Type, objects.MAC, int) {
			entry, _ := firstXattr(t, snap, "/")
			return resources.RT_XATTR_ENTRY, entry, 1
		}},
		{"object", 2, func(t *testing.T, snap *snapshot.Snapshot) (resources.Type, objects.MAC, int) {
			_, object := firstXattr(t, snap, "/")
			return resources.RT_OBJECT, object, 1
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			all := map[string]string{}
			repo := covOnePackfilePerBlob(t)
			snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
				covWriteFile(t, w, "/a.txt", "a file")
				for i := range tc.xattrs {
					attr, value := fmt.Sprintf("user.%02d", i), fmt.Sprintf("value %02d", i)
					require.NoError(t, w.Setxattr("/a.txt", attr, objects.AttributeExtended, strings.NewReader(value)))
					all["/a.txt#"+attr] = value
				}
			})
			rtype, mac, lost := tc.lose(t, snap)
			truncatePackfile(t, repo, packfileOf(t, repo, rtype, mac))

			snap = reload(t, repo, snap)
			var (
				failed []any
				done   = make(chan struct{})
				bus    = snap.AppContext().Events().Listen()
			)
			go func() {
				defer close(done)
				for e := range bus {
					if e.Type == "path.error" {
						failed = append(failed, e.Data["path"])
					}
				}
			}()
			exp := newCovExporter(location.FLAG_EXPORTXATTR)
			err := snap.Export(exp, "/", &snapshot.ExportOptions{})
			snap.AppContext().Events().Close()
			<-done

			require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
			require.Equal(t, []any{"/"}, failed)
			require.Equal(t, map[string]string{"/a.txt": "a file"}, exp.files)
			require.Subset(t, all, exp.xattrs)
			require.Len(t, exp.xattrs, tc.xattrs-lost)
		})
	}
}

// Export hands over only the xattrs of the exported subtree.
func TestExportXattrsOfSubtree(t *testing.T) {
	t.Parallel()
	dirs := []string{"/dir/sub", "/dir/subway"}
	files := []string{
		"/dir/a.txt", "/dir/sub/b.txt", "/dir/sub/b.txt.bak", "/dir/sub/deep/c.txt",
		"/dir/subway/f.txt", "/dir/zzz.txt", "/other/deep/d.txt", "/top.txt", "/zzz/e.txt",
	}
	links := map[string]string{"/one": "/dir/sub", "/two": "/one", "/f2": "/dir/sub/b.txt", "/f1": "/f2"}
	unclean := []string{"/dir/sub/../out.txt", "/dir/sub/./in.txt"}
	repo := covOnePackfilePerBlob(t)
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		for _, p := range files {
			covWriteFile(t, w, p, "a file")
		}
		for name, target := range links {
			require.NoError(t, w.Symlink(target, name, objects.FileInfo{Lmode: 0777}))
		}
		for _, p := range slices.Concat(dirs, files) {
			require.NoError(t, w.Setxattr(p, "user.note", objects.AttributeExtended, strings.NewReader(p)))
		}
		// Setxattr would clean these
		for _, p := range unclean {
			w.records = append(w.records, connectors.NewXattr(p, "user.note", objects.AttributeExtended, func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(p)), nil
			}))
		}
	})

	// exported path to stored path
	all := map[string]string{"/dir/out.txt": "/dir/sub/../out.txt", "/dir/sub/in.txt": "/dir/sub/./in.txt"}
	for _, p := range slices.Concat(dirs, files) {
		all[p] = p
	}
	sub := map[string]string{
		"/dir/sub": "/dir/sub", "/dir/sub/b.txt": "/dir/sub/b.txt", "/dir/sub/b.txt.bak": "/dir/sub/b.txt.bak",
		"/dir/sub/deep/c.txt": "/dir/sub/deep/c.txt", "/dir/sub/in.txt": "/dir/sub/./in.txt",
	}
	file := map[string]string{"/dir/sub/b.txt": "/dir/sub/b.txt"}
	tests := []struct {
		export string
		xattrs map[string]string
	}{
		{"/", all},
		{"/dir/sub", sub},
		{"/dir/sub/", sub},
		{"/two", sub},
		{"/dir/sub/b.txt", file},
		{"/f1", file},
		{"/top.txt", map[string]string{"/top.txt": "/top.txt"}},
	}
	for _, tc := range tests {
		t.Run(tc.export, func(t *testing.T) {
			want := map[string]string{}
			for p, stored := range tc.xattrs {
				want[p+"#user.note"] = stored
			}
			exp := newCovExporter(location.FLAG_EXPORTXATTR)
			require.NoError(t, snap.Export(exp, tc.export, &snapshot.ExportOptions{}))
			require.Equal(t, want, exp.xattrs)
		})
	}

	// /zzz/e.txt comes after /dir/sub in the index
	lost, _ := firstXattr(t, snap, "/zzz/e.txt")
	truncatePackfile(t, repo, packfileOf(t, repo, resources.RT_XATTR_ENTRY, lost))
	snap = reload(t, repo, snap)
	err := snap.Export(newCovExporter(location.FLAG_EXPORTXATTR), "/", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
	err = snap.Export(newCovExporter(location.FLAG_EXPORTXATTR), "/dir/sub", &snapshot.ExportOptions{})
	require.NoError(t, err)

	lost, _ = firstXattr(t, snap, "/dir/sub")
	truncatePackfile(t, repo, packfileOf(t, repo, resources.RT_XATTR_ENTRY, lost))
	snap = reload(t, repo, snap)
	err = snap.Export(newCovExporter(location.FLAG_EXPORTXATTR), "/dir/sub", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
}

// A walk cut short fails the export, though the exporter saw no error.
func TestExportWalkFails(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)
	snap.AppContext().Cancel(nil)

	err := snap.Export(newCovExporter(0), "/", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
	require.ErrorIs(t, err, context.Canceled)
}

// A cancellation that comes after the walk fails the export too, and no xattr
// is handed over.
func TestExportCancelledBeforeXattrs(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)

	// walkdir order checks the context on the first entry only, and the full
	// records buffer keeps the walk from being over by the first record.
	require.Less(t, snap.AppContext().MaxConcurrency*2, 6)
	exp := newCovExporter(location.FLAG_EXPORTXATTR | location.FLAG_WALKDIRORDER)
	exp.onRecord = func() { snap.AppContext().Cancel(nil) }
	err := snap.Export(exp, "/", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, exp.xattrs)
}

func TestExportExporterReturnsEarly(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)

	err := snap.Export(&earlyExporter{}, "/", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
}

// When the exporter returns an error of its own, Export stops the walk and
// hands the error back once the walk is over.
func TestExportExporterFailsEarly(t *testing.T) {
	t.Parallel()
	const files = 1500 // above the 1000 entries between two context checks

	orders := map[string]location.Flags{"dirpack": 0, "walkdir": location.FLAG_WALKDIRORDER}
	for name, flags := range orders {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repo := ptesting.GenerateRepository(t, nil, nil, nil)
			snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
				for i := range files {
					covWriteFile(t, w, fmt.Sprintf("/%04d", i), "x")
				}
			})
			tally, wait := listen(snap.AppContext().Events())

			exp := &earlyExporter{covExporter: covExporter{flags: flags}, err: errCovExport}
			err := snap.Export(exp, "/", &snapshot.ExportOptions{})
			walkOver := false
			select {
			case _, more := <-exp.records:
				walkOver = !more
			default:
			}
			require.True(t, walkOver, "Export returned with the walk still going")
			require.ErrorIs(t, err, errCovExport)

			snap.AppContext().Events().Close()
			wait()
			require.Less(t, tally()["path"], files)
		})
	}
}
