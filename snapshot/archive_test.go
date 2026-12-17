package snapshot_test

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

func TestArchive(t *testing.T) {
	_, snap := generateSnapshot(t)
	defer snap.Close()

	// search for the correct filepath as the path was mkdir temp we cannot hardcode it
	var filepath string
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	for pathname, err := range fs.Pathnames() {
		require.NoError(t, err)
		if strings.Contains(pathname, "dummy.txt") {
			filepath = pathname
		}
	}
	require.NotEmpty(t, filepath)

	fmts := []snapshot.ArchiveFormat{snapshot.ArchiveTar, snapshot.ArchiveTar,
		snapshot.ArchiveZip}

	for _, format := range fmts {
		bufOut := bytes.NewBuffer(nil)
		err = snap.Archive(bufOut, format, []string{filepath}, true)
		require.NoError(t, err)
	}
}

// TestArchiveTarballAndDir covers the tarball (gzip) format and archiving a
// directory path (the "." / rebase branches).
func TestArchiveTarballAndDir(t *testing.T) {
	_, snap := generateSnapshot(t)
	defer snap.Close()

	var buf bytes.Buffer
	// Tarball over the whole tree, with rebase off, exercises the gzip
	// fallthrough and the non-rebased output-path branch.
	require.NoError(t, snap.Archive(&buf, snapshot.ArchiveTarball, []string{"/"}, false))
	require.NotZero(t, buf.Len())

	// Directory path with rebase on hits the "outpath == ''" => "." branch.
	var buf2 bytes.Buffer
	require.NoError(t, snap.Archive(&buf2, snapshot.ArchiveTar, []string{"/"}, true))
}

// TestArchiveInvalidFormat covers the ErrInvalidArchiveFormat branch.
func TestArchiveInvalidFormat(t *testing.T) {
	_, snap := generateSnapshot(t)
	defer snap.Close()

	err := snap.Archive(&bytes.Buffer{}, "bogus", []string{"/"}, true)
	require.ErrorIs(t, err, snapshot.ErrInvalidArchiveFormat)
}

// TestArchiveMissingPath covers the WalkDir-error branch in Archive.
func TestArchiveMissingPath(t *testing.T) {
	_, snap := generateSnapshot(t)
	defer snap.Close()

	err := snap.Archive(&bytes.Buffer{}, snapshot.ArchiveTar, []string{"/no/such/path"}, true)
	require.Error(t, err)
}

// TestArchiveTarXattr checks that a tar archive carries each file's extended
// attributes as SCHILY.xattr PAX records, the convention GNU tar and bsdtar
// read back, and that zip archives still build without them.
func TestArchiveTarXattr(t *testing.T) {
	snap := generateXattrBackup(t)
	defer snap.Close()

	var buf bytes.Buffer
	require.NoError(t, snap.Archive(&buf, snapshot.ArchiveTar, []string{"/tmp/src"}, true))

	want := map[string]map[string]string{
		"plain.txt": {"SCHILY.xattr.com.apple.provenance": "p1"},
		"sub/file.txt": {
			"SCHILY.xattr.com.apple.provenance": "p2",
			"SCHILY.xattr.user.bin":             "a\tb",
			"SCHILY.xattr.user.note":            "note value",
		},
	}

	tr := tar.NewReader(&buf)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.Equal(t, want[hdr.Name], hdr.PAXRecords, hdr.Name)
		delete(want, hdr.Name)
	}
	require.Empty(t, want)

	buf.Reset()
	require.NoError(t, snap.Archive(&buf, snapshot.ArchiveZip, []string{"/tmp/src"}, true))
	require.NotZero(t, buf.Len())
}

// TestArchiveTarXattrTooLarge checks that Archive refuses an extended
// attribute past the size it is willing to hold in a PAX record, rather
// than writing a truncated one.
func TestArchiveTarXattrTooLarge(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	value := strings.Repeat("x", 64<<20+1)
	snap := ptesting.GenerateSnapshot(t, repo, nil,
		ptesting.WithGenerator(func(ch chan<- *connectors.Record) {
			ch <- connectors.NewRecord("/", "", objects.FileInfo{
				Lname: "/", Lmode: os.ModeDir | 0755,
			}, nil, nil)
			ch <- connectors.NewRecord("/big.txt", "", objects.FileInfo{
				Lname: "big.txt", Lmode: 0644, Lsize: 3,
			}, []string{"user.big"}, func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("big")), nil
			})
			ch <- connectors.NewXattr("/big.txt", "user.big", objects.AttributeExtended,
				func() (io.ReadCloser, error) {
					return io.NopCloser(strings.NewReader(value)), nil
				})
		}))
	defer snap.Close()

	var buf bytes.Buffer
	err := snap.Archive(&buf, snapshot.ArchiveTar, []string{"/"}, true)
	require.ErrorIs(t, err, snapshot.ErrXattrTooLarge)
}

// generateTwoSourceSnapshot backs up two mock sources into one snapshot:
// source 0 holds /a/one.txt, source 1 holds /b/two.txt.
func generateTwoSourceSnapshot(t *testing.T) *snapshot.Snapshot {
	t.Helper()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	return generateMultiSourceSnapshot(t, repo,
		[]ptesting.MockFile{ptesting.NewMockFile("a/one.txt", 0644, "one")},
		[]ptesting.MockFile{ptesting.NewMockFile("b/two.txt", 0644, "two")},
	)
}

func generateMultiSourceSnapshot(t *testing.T, repo *repository.Repository, sources ...[]ptesting.MockFile) *snapshot.Snapshot {
	t.Helper()
	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "multi"})
	require.NoError(t, err)

	for _, files := range sources {
		imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{}, "mock", map[string]string{"location": "mock://place"})
		require.NoError(t, err)
		imp.(*ptesting.MockImporter).SetFiles(files)
		src, err := snapshot.NewSource(repo.AppContext(), imp)
		require.NoError(t, err)
		require.NoError(t, builder.Backup(src))
	}

	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, repo.RebuildState())

	snap, err := snapshot.Load(repo, builder.Header.Identifier)
	require.NoError(t, err)
	require.Len(t, snap.SourceViews(), len(sources))
	return snap
}

// tarContents maps each regular file's name in a tar stream to its content.
func tarContents(t *testing.T, data []byte) map[string]string {
	t.Helper()
	out := map[string]string{}
	tr := tar.NewReader(bytes.NewReader(data))
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return out
		}
		require.NoError(t, err)
		body, err := io.ReadAll(tr)
		require.NoError(t, err)
		out[hdr.Name] = string(body)
	}
}

func zipContents(t *testing.T, data []byte) map[string]string {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	out := map[string]string{}
	for _, f := range zr.File {
		rd, err := f.Open()
		require.NoError(t, err)
		body, err := io.ReadAll(rd)
		rd.Close()
		require.NoError(t, err)
		out[f.Name] = string(body)
	}
	return out
}

// Archiving the root of a multi-source snapshot puts each source's tree
// under its own <index>-<type> folder.
func TestArchiveMultiSourceRoot(t *testing.T) {
	snap := generateTwoSourceSnapshot(t)
	defer snap.Close()

	want := map[string]string{
		"0-mock/a/one.txt": "one",
		"1-mock/b/two.txt": "two",
	}

	var buf bytes.Buffer
	require.NoError(t, snap.Archive(&buf, snapshot.ArchiveTar, []string{"/"}, false))
	require.Equal(t, want, tarContents(t, buf.Bytes()))

	buf.Reset()
	require.NoError(t, snap.Archive(&buf, snapshot.ArchiveZip, []string{"/"}, false))
	require.Equal(t, want, zipContents(t, buf.Bytes()))
}

// Only the root may be archived through Archive on a multi-source snapshot,
// and the refusal comes before anything is written.
func TestArchiveMultiSourceRejectsNonRoot(t *testing.T) {
	snap := generateTwoSourceSnapshot(t)
	defer snap.Close()

	for _, paths := range [][]string{
		{"/a"},
		{"/a/one.txt"},
		{"/", "/b"},
		{"/does/not/exist"},
	} {
		var buf bytes.Buffer
		err := snap.Archive(&buf, snapshot.ArchiveTar, paths, false)
		require.Error(t, err, "paths %v", paths)
		require.Zero(t, buf.Len(), "paths %v", paths)
	}
}

// A single-source snapshot keeps the unprefixed layout.
func TestArchiveSingleSourceUnprefixed(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := generateMultiSourceSnapshot(t, repo,
		[]ptesting.MockFile{ptesting.NewMockFile("a/one.txt", 0644, "one")},
	)
	defer snap.Close()

	var buf bytes.Buffer
	require.NoError(t, snap.Archive(&buf, snapshot.ArchiveTar, []string{"/a"}, false))
	require.Equal(t, map[string]string{"a/one.txt": "one"}, tarContents(t, buf.Bytes()))
}

// ArchiveSources takes a separate path list for each source.
func TestArchiveSourcesPerSourcePaths(t *testing.T) {
	snap := generateTwoSourceSnapshot(t)
	defer snap.Close()

	svs := snap.SourceViews()
	targets := []snapshot.SourceArchiveTarget{
		svs[0].NewSourceArchiveTarget([]string{"/a/one.txt"}, true),
		svs[1].NewSourceArchiveTarget([]string{"/b"}, true),
	}

	var buf bytes.Buffer
	require.NoError(t, snap.ArchiveSources(&buf, snapshot.ArchiveTar, targets, false))
	require.Equal(t, map[string]string{
		"0-mock/a/one.txt": "one",
		"1-mock/b/two.txt": "two",
	}, tarContents(t, buf.Bytes()))
}

// Targets built without a prefix are archived at the top of the archive.
func TestArchiveSourcesUnprefixed(t *testing.T) {
	snap := generateTwoSourceSnapshot(t)
	defer snap.Close()

	svs := snap.SourceViews()
	targets := []snapshot.SourceArchiveTarget{
		svs[1].NewSourceArchiveTarget([]string{"/b"}, false),
	}

	var buf bytes.Buffer
	require.NoError(t, snap.ArchiveSources(&buf, snapshot.ArchiveTar, targets, false))
	require.Equal(t, map[string]string{"b/two.txt": "two"}, tarContents(t, buf.Bytes()))
}

// A path missing from the source it is asked of fails the archive.
func TestArchiveSourcesMissingPath(t *testing.T) {
	snap := generateTwoSourceSnapshot(t)
	defer snap.Close()

	svs := snap.SourceViews()
	targets := []snapshot.SourceArchiveTarget{
		svs[0].NewSourceArchiveTarget([]string{"/b"}, true),
	}
	require.Error(t, snap.ArchiveSources(&bytes.Buffer{}, snapshot.ArchiveTar, targets, false))
}

// Targets must come from the snapshot being archived.
func TestArchiveSourcesForeignTarget(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := generateMultiSourceSnapshot(t, repo,
		[]ptesting.MockFile{ptesting.NewMockFile("a/one.txt", 0644, "one")},
		[]ptesting.MockFile{ptesting.NewMockFile("b/two.txt", 0644, "two")},
	)
	defer snap.Close()
	other := generateMultiSourceSnapshot(t, repo,
		[]ptesting.MockFile{ptesting.NewMockFile("c/three.txt", 0644, "three")},
	)
	defer other.Close()

	targets := []snapshot.SourceArchiveTarget{
		other.SourceViews()[0].NewSourceArchiveTarget([]string{"/"}, false),
	}
	var buf bytes.Buffer
	require.Error(t, snap.ArchiveSources(&buf, snapshot.ArchiveTar, targets, false))
	require.Zero(t, buf.Len())
}

// A zero-value target is rejected rather than crashing.
func TestArchiveSourcesZeroTarget(t *testing.T) {
	snap := generateTwoSourceSnapshot(t)
	defer snap.Close()

	var buf bytes.Buffer
	require.Error(t, snap.ArchiveSources(&buf, snapshot.ArchiveTar, []snapshot.SourceArchiveTarget{{}}, false))
	require.Zero(t, buf.Len())
}
