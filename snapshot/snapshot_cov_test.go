package snapshot_test

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	"github.com/PlakarKorp/kloset/snapshot/header"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

func covReadFile(t *testing.T, snap *snapshot.Snapshot, name string) string {
	t.Helper()
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	rd, err := fs.Open(name)
	require.NoError(t, err)
	defer rd.Close()
	data, err := io.ReadAll(rd)
	require.NoError(t, err)
	return string(data)
}

// covMetaImporter imports one file and returns importer metadata.
type covMetaImporter struct{ meta map[string]string }

func (covMetaImporter) Origin() string                  { return "meta" }
func (covMetaImporter) Type() string                    { return "meta" }
func (covMetaImporter) Root() string                    { return "/" }
func (covMetaImporter) Flags() location.Flags           { return location.FLAG_NEEDACK }
func (covMetaImporter) Ping(ctx context.Context) error  { return nil }
func (covMetaImporter) Close(ctx context.Context) error { return nil }
func (m covMetaImporter) Import(ctx context.Context, records chan<- *connectors.Record, results <-chan *connectors.Result) (map[string]string, error) {
	go func() {
		defer close(records)
		records <- connectors.NewRecord("/", "", objects.FileInfo{Lname: "/", Lmode: os.ModeDir | 0755}, nil, nil)
		records <- connectors.NewRecord("/f", "", objects.FileInfo{Lname: "f", Lmode: 0644, Lsize: 1}, nil,
			func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("f")), nil })
	}()
	for res := range results {
		if res.Err != nil {
			return nil, res.Err
		}
	}
	return m.meta, nil
}

// covMetaExporter remembers the metadata it is handed.
type covMetaExporter struct {
	covExporter
	meta map[string]string
}

func (e *covMetaExporter) Export(ctx context.Context, meta map[string]string, records <-chan *connectors.Record, results chan<- *connectors.Result) error {
	e.meta = meta
	return e.covExporter.Export(ctx, meta, records, results)
}

// Importer metadata is recorded, sorted, in the source header and handed
// back to exporters.
func TestImporterMetadataRoundTrip(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "meta"})
	require.NoError(t, err)

	meta := map[string]string{"zone": "eu", "account": "42", "bucket": "b"}
	source, err := snapshot.NewSource(repo.AppContext(), covMetaImporter{meta: meta})
	require.NoError(t, err)
	require.NoError(t, builder.Backup(source))
	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, repo.RebuildState())

	snap := covLoad(t, repo, builder.Header.Identifier)
	require.Equal(t, []header.KeyValue{
		{Key: "account", Value: "42"},
		{Key: "bucket", Value: "b"},
		{Key: "zone", Value: "eu"},
	}, snap.Header.GetSource(0).Context)

	exp := &covMetaExporter{covExporter: *newCovExporter(0)}
	require.NoError(t, snap.Export(exp, "/", &snapshot.ExportOptions{}))
	require.Equal(t, meta, exp.meta)
	require.Equal(t, map[string]string{"/f": "f"}, exp.files)
}

// A synchronization whose destination is cancelled fails instead of
// committing a partial copy, whatever the source holds.
func TestSynchronizeCancelled(t *testing.T) {
	t.Parallel()
	sources := map[string]func(*testing.T, *covWriter){
		"files": func(t *testing.T, w *covWriter) {
			covWriteFile(t, w, "/a.txt", "a")
		},
		"xattrs": func(t *testing.T, w *covWriter) {
			covWriteFile(t, w, "/a.txt", "a")
			require.NoError(t, w.Setxattr("/a.txt", "user.k", objects.AttributeExtended, strings.NewReader("v")))
		},
		"errors": func(t *testing.T, w *covWriter) {
			covWriteFile(t, w, "/a.txt", "a")
			require.Error(t, w.Fail("/denied", os.ErrPermission))
		},
	}
	for name, fill := range sources {
		t.Run(name, func(t *testing.T) {
			srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
			dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)

			src := covWriteSnapshot(t, srcRepo, func(b *snapshot.Builder, w *covWriter) { fill(t, w) })

			dst, err := snapshot.Create(dstRepo, repository.DefaultType, "", src.Header.Identifier, &snapshot.BuilderOptions{Name: "sync", NoCheckpoint: true})
			require.NoError(t, err)

			dstRepo.AppContext().Cancel(errors.New("stop right there"))

			require.Error(t, src.Synchronize(dst))
			require.NoError(t, dst.Close())

			_, err = snapshot.Load(dstRepo, src.Header.Identifier)
			require.Error(t, err)
		})
	}
}

// Entries recorded below a symlink are not restored through it: an exporter
// would otherwise write outside the restored tree.
func TestExportSkipsEntriesBelowSymlink(t *testing.T) {
	t.Parallel()
	for name, flags := range map[string]location.Flags{
		"dirpack": 0,
	} {
		t.Run(name, func(t *testing.T) {
			repo := ptesting.GenerateRepository(t, nil, nil, nil)
			snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
				covWriteFile(t, w, "/real/ok.txt", "ok")
				require.NoError(t, w.Symlink("/etc", "/real/link", objects.FileInfo{Lmode: 0777}))
				covWriteFile(t, w, "/real/link/passwd", "evil")
				covWriteFile(t, w, "/real/link/deep/x", "evil too")
			})

			exp := newCovExporter(flags)
			require.ErrorIs(t, snap.Export(exp, "/", &snapshot.ExportOptions{}), snapshot.ErrExportIncomplete)
			require.Equal(t, map[string]string{"/real/ok.txt": "ok"}, exp.files)
			require.Equal(t, map[string]string{"/real/link": "/etc"}, exp.links)
		})
	}
}
