package snapshot_test

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"sync"
	"testing"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

type msSource struct {
	root  string
	files map[string]string // pathname under root -> content
	meta  map[string]string
}

// metaImporter is a MockImporter that reports meta, which becomes the
// source's context in the snapshot header.
type metaImporter struct {
	*ptesting.MockImporter
	meta map[string]string
}

func (m *metaImporter) Import(ctx context.Context, records chan<- *connectors.Record, results <-chan *connectors.Result) (map[string]string, error) {
	if _, err := m.MockImporter.Import(ctx, records, results); err != nil {
		return nil, err
	}
	return m.meta, nil
}

func msSnapshot(t *testing.T, sources ...msSource) (*repository.Repository, *snapshot.Snapshot) {
	t.Helper()
	return msSnapshotIn(t, ptesting.GenerateRepository(t, nil, nil, nil), sources...)
}

func msSnapshotIn(t *testing.T, repo *repository.Repository, sources ...msSource) (*repository.Repository, *snapshot.Snapshot) {
	t.Helper()

	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{
		Name: "multi_source",
	})
	require.NoError(t, err)

	for _, s := range sources {
		imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{},
			"mock", map[string]string{"location": "mock://place"})
		require.NoError(t, err)
		mock := imp.(*ptesting.MockImporter)
		mock.FakeRoot = s.root

		var files []ptesting.MockFile
		for name, content := range s.files {
			files = append(files, ptesting.NewMockFile(s.root+"/"+name, 0644, content))
		}
		mock.SetFiles(files)

		src, err := snapshot.NewSource(repo.AppContext(), &metaImporter{MockImporter: mock, meta: s.meta})
		require.NoError(t, err)
		require.NoError(t, builder.Backup(src))
	}

	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, builder.Repository().RebuildState())

	snap, err := snapshot.Load(repo, builder.Header.Identifier)
	require.NoError(t, err)
	t.Cleanup(func() { snap.Close() })
	return repo, snap
}

// recordingExporter keeps the regular files it receives, keyed by pathname,
// and the meta of every Export call.
type recordingExporter struct {
	mu    sync.Mutex
	files map[string]string
	metas []map[string]string
}

func newRecordingExporter() *recordingExporter {
	return &recordingExporter{files: map[string]string{}}
}

func (e *recordingExporter) Origin() string                  { return "rec" }
func (e *recordingExporter) Type() string                    { return "rec" }
func (e *recordingExporter) Root() string                    { return "/" }
func (e *recordingExporter) Flags() location.Flags           { return 0 }
func (e *recordingExporter) Ping(ctx context.Context) error  { return nil }
func (e *recordingExporter) Close(ctx context.Context) error { return nil }

func (e *recordingExporter) Export(ctx context.Context, meta map[string]string, records <-chan *connectors.Record, results chan<- *connectors.Result) error {
	defer close(results)

	e.mu.Lock()
	e.metas = append(e.metas, meta)
	e.mu.Unlock()

	for record := range records {
		if record.Err == nil && !record.IsXattr && record.FileInfo.Mode().IsRegular() {
			data, err := io.ReadAll(record.Reader)
			if err != nil {
				results <- record.Error(err)
				continue
			}
			e.mu.Lock()
			e.files[record.Pathname] = string(data)
			e.mu.Unlock()
		}
		results <- record.Ok()
	}
	return nil
}

func twoSources(t *testing.T) (*repository.Repository, *snapshot.Snapshot) {
	return msSnapshot(t,
		msSource{root: "/srcA", files: map[string]string{"a.txt": "from A"}, meta: map[string]string{"origin": "A"}},
		msSource{root: "/srcB", files: map[string]string{"b.txt": "from B"}, meta: map[string]string{"origin": "B"}},
	)
}

func TestExportMultiSourceAllSources(t *testing.T) {
	_, snap := twoSources(t)
	exp := newRecordingExporter()

	require.NoError(t, snap.Export(exp, "/", &snapshot.ExportOptions{}))

	require.Equal(t, map[string]string{
		"/srcA/a.txt": "from A",
		"/srcB/b.txt": "from B",
	}, exp.files)
}

// A path must exist in every source Export walks; pick the source with
// ExportTargets to export a path only one of them has.
func TestExportMultiSourcePathInOneSource(t *testing.T) {
	_, snap := twoSources(t)
	exp := newRecordingExporter()

	err := snap.Export(exp, "/srcB", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Empty(t, exp.files)
}

func TestExportMultiSourcePathInNoSource(t *testing.T) {
	_, snap := twoSources(t)
	exp := newRecordingExporter()

	err := snap.Export(exp, "/nowhere", &snapshot.ExportOptions{})
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Empty(t, exp.files)
}

func TestExportTargetsRoutesEachSourceToItsExporter(t *testing.T) {
	_, snap := twoSources(t)
	expA, expB := newRecordingExporter(), newRecordingExporter()

	require.NoError(t, snap.ExportTargets([]snapshot.SourceExportTarget{
		{SourceIndex: 0, Exporter: expA, Pathname: "/srcA"},
		{SourceIndex: 1, Exporter: expB, Pathname: "/srcB"},
	}, &snapshot.ExportOptions{}))

	require.Equal(t, map[string]string{"/a.txt": "from A"}, expA.files)
	require.Equal(t, map[string]string{"/b.txt": "from B"}, expB.files)
}

func TestExportTargetsPassesEachSourceItsOwnMeta(t *testing.T) {
	_, snap := twoSources(t)
	expA, expB := newRecordingExporter(), newRecordingExporter()

	require.NoError(t, snap.ExportTargets([]snapshot.SourceExportTarget{
		{SourceIndex: 0, Exporter: expA, Pathname: "/srcA"},
		{SourceIndex: 1, Exporter: expB, Pathname: "/srcB"},
	}, &snapshot.ExportOptions{}))

	require.Len(t, expA.metas, 1)
	require.Equal(t, "A", expA.metas[0]["origin"])
	require.Len(t, expB.metas, 1)
	require.Equal(t, "B", expB.metas[0]["origin"])
}

func TestExportTargetsOnlyExportsTargetedSources(t *testing.T) {
	_, snap := twoSources(t)
	exp := newRecordingExporter()

	require.NoError(t, snap.ExportTargets([]snapshot.SourceExportTarget{
		{SourceIndex: 1, Exporter: exp, Pathname: "/"},
	}, &snapshot.ExportOptions{}))

	require.Equal(t, map[string]string{"/srcB/b.txt": "from B"}, exp.files)
}

func TestExportTargetsRejectsUnknownSource(t *testing.T) {
	for _, idx := range []int{-1, 2} {
		_, snap := twoSources(t)
		exp := newRecordingExporter()

		err := snap.ExportTargets([]snapshot.SourceExportTarget{
			{SourceIndex: 0, Exporter: exp, Pathname: "/"},
			{SourceIndex: idx, Exporter: exp, Pathname: "/"},
		}, &snapshot.ExportOptions{})
		require.Error(t, err, "index %d", idx)
		require.Empty(t, exp.files, "nothing is exported when a target is invalid (index %d)", idx)
	}
}

// A missing path fails the run before any target is exported.
func TestExportTargetsRejectsMissingPath(t *testing.T) {
	_, snap := twoSources(t)
	expA, expB := newRecordingExporter(), newRecordingExporter()

	err := snap.ExportTargets([]snapshot.SourceExportTarget{
		{SourceIndex: 0, Exporter: expA, Pathname: "/srcA"},
		{SourceIndex: 1, Exporter: expB, Pathname: "/srcA"},
	}, &snapshot.ExportOptions{})
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Empty(t, expA.files)
	require.Empty(t, expB.files)
}

// A source whose filesystem cannot be read is a failure, not a source that
// lacks the path.
func TestExportMultiSourceUnreadableSourceFails(t *testing.T) {
	repo, snap := twoSources(t)
	root := snap.Header.GetSource(1).VFS.Root
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_VFS_BTREE, root)))
	snap = reload(t, repo, snap)

	err := snap.Export(newRecordingExporter(), "/", &snapshot.ExportOptions{})
	require.Error(t, err)
	require.False(t, errors.Is(err, fs.ErrNotExist), "a read failure must not be reported as a missing path: %v", err)
}

// failingExporter fails every Export call without reading a record.
type failingExporter struct{ recordingExporter }

var errDestination = errors.New("destination unavailable")

func (e *failingExporter) Export(ctx context.Context, meta map[string]string, records <-chan *connectors.Record, results chan<- *connectors.Result) error {
	close(results)
	return errDestination
}

// loseFileContent deletes the content of name in source idx, so that the
// file can be walked but not read.
func loseFileContent(t *testing.T, repo *repository.Repository, snap *snapshot.Snapshot, idx int, name string) {
	t.Helper()

	pvfs, err := snap.SourceViews()[idx].Filesystem()
	require.NoError(t, err)
	e, err := pvfs.GetEntry(name)
	require.NoError(t, err)
	obj, err := snap.LookupObject(e.Object)
	require.NoError(t, err)
	require.NotEmpty(t, obj.Chunks)
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_CHUNK, obj.Chunks[0].ContentMAC)))
}

func damageableSources(t *testing.T) (*repository.Repository, *snapshot.Snapshot) {
	return msSnapshotIn(t, covOnePackfilePerBlob(t),
		msSource{root: "/srcA", files: map[string]string{"lost.txt": "lost in A", "kept.txt": "kept in A"}},
		msSource{root: "/srcB", files: map[string]string{"lost.txt": "lost in B", "kept.txt": "kept in B"}},
	)
}

// An incomplete source does not stop the others from being exported.
func TestExportTargetsGoesOnAfterIncompleteSource(t *testing.T) {
	repo, snap := damageableSources(t)
	loseFileContent(t, repo, snap, 0, "/srcA/lost.txt")
	snap = reload(t, repo, snap)
	expA, expB := newRecordingExporter(), newRecordingExporter()

	err := snap.ExportTargets([]snapshot.SourceExportTarget{
		{SourceIndex: 0, Exporter: expA, Pathname: "/srcA"},
		{SourceIndex: 1, Exporter: expB, Pathname: "/srcB"},
	}, &snapshot.ExportOptions{})

	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
	require.Equal(t, map[string]string{"/kept.txt": "kept in A"}, expA.files)
	require.Equal(t, map[string]string{"/lost.txt": "lost in B", "/kept.txt": "kept in B"}, expB.files)
}

// Every incomplete source is reported, not only the first.
func TestExportReportsEveryIncompleteSource(t *testing.T) {
	repo, snap := damageableSources(t)
	loseFileContent(t, repo, snap, 0, "/srcA/lost.txt")
	loseFileContent(t, repo, snap, 1, "/srcB/lost.txt")
	snap = reload(t, repo, snap)
	exp := newRecordingExporter()

	err := snap.Export(exp, "/", &snapshot.ExportOptions{})

	require.ErrorIs(t, err, snapshot.ErrExportIncomplete)
	require.ErrorContains(t, err, "source 0")
	require.ErrorContains(t, err, "source 1")
	require.Equal(t, map[string]string{"/srcA/kept.txt": "kept in A", "/srcB/kept.txt": "kept in B"}, exp.files)
}

// Any other failure stops the run: the targets after it are not exported.
func TestExportTargetsStopsOnFailure(t *testing.T) {
	_, snap := twoSources(t)
	failing, expB := &failingExporter{}, newRecordingExporter()

	err := snap.ExportTargets([]snapshot.SourceExportTarget{
		{SourceIndex: 0, Exporter: failing, Pathname: "/srcA"},
		{SourceIndex: 1, Exporter: expB, Pathname: "/srcB"},
	}, &snapshot.ExportOptions{})

	require.ErrorIs(t, err, errDestination)
	require.False(t, errors.Is(err, snapshot.ErrExportIncomplete), "a failed target is not an incomplete one: %v", err)
	require.Empty(t, expB.files)
}
