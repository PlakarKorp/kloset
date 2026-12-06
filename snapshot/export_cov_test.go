package snapshot_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

var errCovExport = errors.New("destination refused")

// covExporter collects everything Export hands over, or refuses every
// non-xattr record when failAll is set.
type covExporter struct {
	flags   location.Flags
	failAll bool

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

// Every record the exporter refuses is reported as an error of its kind.
func TestExportReportsExporterFailures(t *testing.T) {
	t.Parallel()
	snap := covExportSnapshot(t)
	tally, wait := listen(snap.AppContext().Events())

	exp := newCovExporter(0)
	exp.failAll = true
	require.NoError(t, snap.Export(exp, "/", &snapshot.ExportOptions{}))

	snap.AppContext().Events().Close()
	wait()

	seen := tally()
	require.Equal(t, len(covExportTree), seen["file.error"])
	require.Equal(t, 1, seen["symlink.error"])
	require.Equal(t, 3, seen["directory.error"]) // /, /dir, /dir/sub
	require.Equal(t, seen["file.error"]+seen["symlink.error"]+seen["directory.error"], seen["path.error"])
	require.Zero(t, seen["path.ok"])
}
