package snapshot_test

import (
	"fmt"
	"io"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// namedImporter lets each source of a snapshot carry its own origin and type,
// which MockImporter hardcodes.
type namedImporter struct {
	*ptesting.MockImporter
	origin, typ string
}

func (n *namedImporter) Origin() string { return n.origin }
func (n *namedImporter) Type() string   { return n.typ }

type testSource struct {
	origin, typ, root string
	files             []ptesting.MockFile
}

// generateMultiSourceSnapshot backs up every source into one snapshot, one
// Backup call per source, the way the backup command does.
func generateMultiSourceSnapshot(t *testing.T, repo *repository.Repository, sources []testSource) *snapshot.Snapshot {
	t.Helper()

	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{
		Name: "multi-source",
	})
	require.NoError(t, err)

	for _, s := range sources {
		imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{}, "mock",
			map[string]string{"location": "mock://" + s.origin})
		require.NoError(t, err)
		mock := imp.(*ptesting.MockImporter)
		mock.FakeRoot = s.root
		mock.SetFiles(s.files)

		src, err := snapshot.NewSource(repo.AppContext(), &namedImporter{mock, s.origin, s.typ})
		require.NoError(t, err)
		require.NoError(t, builder.Backup(src))
	}

	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, builder.Repository().RebuildState())

	snap, err := snapshot.Load(repo, builder.Header.Identifier)
	require.NoError(t, err)
	require.Len(t, snap.SourceViews(), len(sources))
	return snap
}

func makeSources(n int) []testSource {
	sources := make([]testSource, n)
	for i := range sources {
		dir := fmt.Sprintf("src%d", i)
		files := []ptesting.MockFile{ptesting.NewMockDir(dir)}
		// a different file count per source, so a summary or a file landing
		// in the wrong source shows
		for j := 0; j <= i; j++ {
			files = append(files, ptesting.NewMockFile(
				fmt.Sprintf("%s/file%d.txt", dir, j), 0644,
				fmt.Sprintf("source %d file %d", i, j)))
		}
		sources[i] = testSource{
			origin: fmt.Sprintf("host%d", i),
			typ:    fmt.Sprintf("type%d", i),
			root:   "/" + dir,
			files:  files,
		}
	}
	return sources
}

func synchronizeInto(t *testing.T, srcSnap *snapshot.Snapshot, opts *snapshot.BuilderOptions) *snapshot.Snapshot {
	t.Helper()

	dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	dst, err := snapshot.Create(dstRepo, repository.DefaultType, "", srcSnap.Header.Identifier, opts)
	require.NoError(t, err)

	require.NoError(t, srcSnap.Synchronize(dst))
	require.NoError(t, dst.Close())
	require.NoError(t, dst.Repository().RebuildState())

	synced, err := snapshot.Load(dstRepo, dst.Header.Identifier)
	require.NoError(t, err)
	return synced
}

func readFile(t *testing.T, sv *snapshot.SourceView, path string) string {
	t.Helper()

	fs, err := sv.Filesystem()
	require.NoError(t, err)
	e, err := fs.GetEntry(path)
	require.NoError(t, err, path)
	rd, err := e.Open(fs)
	require.NoError(t, err)
	defer rd.Close()
	data, err := io.ReadAll(rd)
	require.NoError(t, err)
	return string(data)
}

func TestSynchronizeAllSources(t *testing.T) {
	for _, n := range []int{1, 2, 3, 5} {
		t.Run(fmt.Sprintf("%d sources", n), func(t *testing.T) {
			sources := makeSources(n)
			srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
			srcSnap := generateMultiSourceSnapshot(t, srcRepo, sources)
			defer srcSnap.Close()

			before, err := srcSnap.Header.Serialize()
			require.NoError(t, err)

			synced := synchronizeInto(t, srcSnap, &snapshot.BuilderOptions{Name: "sync"})
			defer synced.Close()

			after, err := srcSnap.Header.Serialize()
			require.NoError(t, err)
			require.Equal(t, before, after, "source header modified by synchronize")

			srcViews := srcSnap.SourceViews()
			dstViews := synced.SourceViews()
			require.Len(t, dstViews, n)

			for i, s := range sources {
				srcHdr, dstHdr := srcViews[i].Header(), dstViews[i].Header()
				require.Equal(t, s.origin, dstHdr.Importer.Origin, "source %d", i)
				require.Equal(t, s.typ, dstHdr.Importer.Type, "source %d", i)
				require.Equal(t, srcHdr.Importer.Directory, dstHdr.Importer.Directory, "source %d", i)
				require.Equal(t, srcViews[i].Summary(), dstViews[i].Summary(), "source %d", i)

				for j := 0; j <= i; j++ {
					path := fmt.Sprintf("%s/file%d.txt", s.root, j)
					require.Equal(t, fmt.Sprintf("source %d file %d", i, j), readFile(t, dstViews[i], path))
				}

				// nothing from another source leaked into this one
				fs, err := dstViews[i].Filesystem()
				require.NoError(t, err)
				for k, other := range sources {
					if k == i {
						continue
					}
					_, err := fs.GetEntry(other.root + "/file0.txt")
					require.Error(t, err, "source %d holds a file of source %d", i, k)
				}
			}
		})
	}
}

func TestSynchronizeAllSourcesNoCommit(t *testing.T) {
	srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	srcSnap := generateMultiSourceSnapshot(t, srcRepo, makeSources(3))
	defer srcSnap.Close()

	// NoCommit pushes no state, so the result cannot be loaded back: check
	// the header the builder wrote instead.
	dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	dst, err := snapshot.Create(dstRepo, repository.DefaultType, "", srcSnap.Header.Identifier,
		&snapshot.BuilderOptions{Name: "sync", NoCommit: true})
	require.NoError(t, err)
	defer dst.Close()

	require.NoError(t, srcSnap.Synchronize(dst))
	require.Len(t, dst.Header.Sources, 3)
}

// Errors recorded in one source only must be carried over to that source, and
// not be miscounted against another.
func TestSynchronizeAllSourcesWithErrors(t *testing.T) {
	sources := makeSources(3)
	// unreadable, so the backup records an error for it
	sources[1].files = append(sources[1].files, ptesting.NewMockFile("src1/locked.txt", 0000, "secret"))

	srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	srcSnap := generateMultiSourceSnapshot(t, srcRepo, sources)
	defer srcSnap.Close()

	errorCount := func(sv *snapshot.SourceView) uint64 {
		s := sv.Summary()
		return s.Directory.Errors + s.Below.Errors
	}
	srcViews := srcSnap.SourceViews()
	require.Zero(t, errorCount(srcViews[0]))
	require.NotZero(t, errorCount(srcViews[1]))
	require.Zero(t, errorCount(srcViews[2]))

	synced := synchronizeInto(t, srcSnap, &snapshot.BuilderOptions{Name: "sync"})
	defer synced.Close()

	dstViews := synced.SourceViews()
	require.Len(t, dstViews, 3)
	for i := range srcViews {
		require.Equal(t, errorCount(srcViews[i]), errorCount(dstViews[i]), "source %d", i)
	}
}
