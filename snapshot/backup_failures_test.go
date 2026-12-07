package snapshot_test

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

var errCovImport = errors.New("importer blew up")

// covFailingImporter fails the import as a whole, after sending records
// first when withRecords is set.
type covFailingImporter struct{ withRecords bool }

func (covFailingImporter) Origin() string                  { return "failing" }
func (covFailingImporter) Type() string                    { return "failing" }
func (covFailingImporter) Root() string                    { return "/" }
func (covFailingImporter) Flags() location.Flags           { return 0 }
func (covFailingImporter) Ping(ctx context.Context) error  { return nil }
func (covFailingImporter) Close(ctx context.Context) error { return nil }
func (f covFailingImporter) Import(ctx context.Context, records chan<- *connectors.Record, results <-chan *connectors.Result) (map[string]string, error) {
	defer close(records)
	if f.withRecords {
		records <- connectors.NewRecord("/", "", objects.FileInfo{Lname: "/", Lmode: os.ModeDir | 0755}, nil, nil)
		records <- connectors.NewRecord("/a", "", objects.FileInfo{Lname: "a", Lmode: 0644, Lsize: 1}, nil,
			func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("a")), nil })
	}
	return nil, errCovImport
}

// covBrokenReader yields some bytes, then fails.
type covBrokenReader struct{ sent bool }

var errCovRead = errors.New("disk on fire")

func (r *covBrokenReader) Read(p []byte) (int, error) {
	if r.sent {
		return 0, errCovRead
	}
	r.sent = true
	return copy(p, "partial"), nil
}
func (r *covBrokenReader) Close() error { return nil }

func covErrors(t *testing.T, snap *snapshot.Snapshot) map[string]string {
	t.Helper()
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	out := make(map[string]string)
	for item, err := range fs.Errors("/") {
		require.NoError(t, err)
		out[item.Name] = item.Error
	}
	return out
}

// A failing importer fails the backup: nothing is appended to the header and
// the builder can still be released.
func TestBackupImporterFailure(t *testing.T) {
	t.Parallel()
	covBackupImporterFailure(t, covFailingImporter{})
}

func covBackupImporterFailure(t *testing.T, imp covFailingImporter) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "failing"})
	require.NoError(t, err)

	source, err := snapshot.NewSource(repo.AppContext(), imp)
	require.NoError(t, err)

	err = builder.Backup(source)
	require.ErrorIs(t, err, errCovImport)
	require.Empty(t, builder.Header.Sources)
	require.NoError(t, builder.Close())
}

// Per-file failures are not fatal: each one surfaces in the snapshot's error
// listing and is counted in the summary, while the rest is backed up.
func TestBackupRecordsPerFileErrors(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := ptesting.GenerateSnapshot(t, repo, nil, ptesting.WithGenerator(func(ch chan<- *connectors.Record) {
		ch <- connectors.NewRecord("/", "", objects.FileInfo{Lname: "/", Lmode: os.ModeDir | 0755}, nil, nil)
		ch <- connectors.NewRecord("/good", "", objects.FileInfo{Lname: "good", Lmode: 0644, Lsize: 4}, nil,
			func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("good")), nil })
		// fails mid-read
		ch <- connectors.NewRecord("/midread", "", objects.FileInfo{Lname: "midread", Lmode: 0644, Lsize: 100}, nil,
			func() (io.ReadCloser, error) { return &covBrokenReader{}, nil })
		// cannot even be opened
		ch <- connectors.NewRecord("/noopen", "", objects.FileInfo{Lname: "noopen", Lmode: 0644, Lsize: 1}, nil,
			func() (io.ReadCloser, error) { return nil, os.ErrPermission })
		// a regular file with no content source at all
		ch <- &connectors.Record{Pathname: "/noreader", FileInfo: objects.FileInfo{Lname: "noreader", Lmode: 0644}}
		// an xattr that cannot be read
		ch <- connectors.NewXattr("/good", "user.broken", objects.AttributeExtended,
			func() (io.ReadCloser, error) { return nil, os.ErrPermission })
	}))
	defer snap.Close()

	errs := covErrors(t, snap)
	require.Contains(t, errs, "/midread")
	require.Contains(t, errs["/midread"], errCovRead.Error())
	require.Contains(t, errs, "/noopen")
	require.Contains(t, errs, "/noreader")
	require.Contains(t, errs, "/good", "the failed xattr is reported against its file")

	fsys, err := snap.Filesystem()
	require.NoError(t, err)
	for _, p := range []string{"/midread", "/noopen", "/noreader"} {
		_, err := fsys.GetEntry(p)
		require.ErrorIs(t, err, fs.ErrNotExist, p)
	}

	rd, err := fsys.Open("/good")
	require.NoError(t, err)
	data, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.Equal(t, "good", string(data))

	summary := snap.Header.GetSource(0).Summary
	require.Equal(t, uint64(len(errs)), summary.Directory.Errors+summary.Below.Errors)
}

// A read rate limit throttles the backup but must not alter what is stored.
func TestBackupWithMaxReadRate(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "throttled"})
	require.NoError(t, err)

	imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{}, "mock", map[string]string{"location": "mock://place"})
	require.NoError(t, err)
	imp.(*ptesting.MockImporter).SetFiles([]ptesting.MockFile{ptesting.NewMockFile("slow.txt", 0644, "throttled content")})

	source, err := snapshot.NewSource(repo.AppContext(), imp)
	require.NoError(t, err)
	source.SetMaxReadRate(1 << 30)
	require.Equal(t, int64(1<<30), source.MaxReadRate())

	require.NoError(t, builder.Backup(source))
	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, repo.RebuildState())

	snap := covLoad(t, repo, builder.Header.Identifier)
	fsys, err := snap.Filesystem()
	require.NoError(t, err)
	rd, err := fsys.Open("/slow.txt")
	require.NoError(t, err)
	data, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.Equal(t, "throttled content", string(data))
}

// ForcedTimestamp backdates a snapshot, but a timestamp in the future is
// ignored.
func TestBuilderForcedTimestamp(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	past := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	b, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{
		Name: "past", ForcedTimestamp: past, NoCheckpoint: true,
	})
	require.NoError(t, err)
	require.True(t, b.Header.Timestamp.Equal(past))
	require.NoError(t, b.Close())

	future := time.Now().Add(24 * time.Hour)
	b, err = snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{
		Name: "future", ForcedTimestamp: future, NoCheckpoint: true,
	})
	require.NoError(t, err)
	require.True(t, b.Header.Timestamp.Before(future))
	require.NoError(t, b.Close())
}

// A backup cancelled before it runs fails instead of producing a snapshot.
func TestBackupCancelled(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "cancelled", NoCheckpoint: true})
	require.NoError(t, err)

	imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{}, "mock", map[string]string{"location": "mock://place"})
	require.NoError(t, err)
	var files []ptesting.MockFile
	for i := range 50 {
		files = append(files, ptesting.NewMockFile(filepath.Join("d", strings.Repeat("f", i+1)), 0644, "content"))
	}
	imp.(*ptesting.MockImporter).SetFiles(files)
	source, err := snapshot.NewSource(repo.AppContext(), imp)
	require.NoError(t, err)

	repo.AppContext().Cancel(errors.New("user hit ^C"))
	require.Error(t, builder.Backup(source))
	require.Empty(t, builder.Header.Sources)
	require.NoError(t, builder.Close())
}

// Same, with records still being processed when the importer fails: the
// workers must be done before the source context is released.
func TestBackupImporterFailureInFlight(t *testing.T) {
	covBackupImporterFailure(t, covFailingImporter{withRecords: true})
}

// An importer cannot put entries below a path it recorded as a file or a
// symlink: the backup fails rather than record two entries at that path.
func TestBackupRejectsEntriesBelowNonDirectory(t *testing.T) {
	t.Parallel()
	for name, add := range map[string]func(*covWriter) error{
		"symlink": func(w *covWriter) error {
			return w.Symlink("/etc", "/real/link", objects.FileInfo{Lmode: 0777})
		},
		"file": func(w *covWriter) error {
			return w.WriteFile("/real/link", objects.FileInfo{Lmode: 0644, Lsize: -1}, strings.NewReader("data"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			repo := ptesting.GenerateRepository(t, nil, nil, nil)
			builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "below"})
			require.NoError(t, err)

			w, err := covNewWriter(builder, "mem://below", "mem", "/")
			require.NoError(t, err)
			covWriteFile(t, w, "/real/ok.txt", "ok")
			require.NoError(t, add(w))
			covWriteFile(t, w, "/real/link/passwd", "below")
			covWriteFile(t, w, "/real/link/deep/x", "further below")

			require.ErrorContains(t, w.Close(), "/real/link: entries below a non-directory")
			require.Empty(t, builder.Header.Sources)
			require.NoError(t, builder.Close())
		})
	}
}
