package locate_test

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/locate"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

func TestParseSnapshotSource(t *testing.T) {
	tests := []struct {
		name       string
		input      string
		wantPrefix string
		wantIdx    int
		wantErr    bool
	}{
		{name: "no source selects all", input: "abc", wantPrefix: "abc", wantIdx: -1},
		{name: "explicit source", input: "abc@1", wantPrefix: "abc", wantIdx: 1},
		{name: "source zero", input: "abc@0", wantPrefix: "abc", wantIdx: 0},
		{name: "empty index", input: "abc@", wantErr: true},
		{name: "non-numeric index", input: "abc@x", wantErr: true},
		{name: "negative index", input: "abc@-1", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefix, idx, err := locate.ParseSnapshotSource(tt.input)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantPrefix, prefix)
			require.Equal(t, tt.wantIdx, idx)
		})
	}
}

// generateMultiSourceSnapshot builds one snapshot with a source per root, in
// order, each holding a single file under its root.
func generateMultiSourceSnapshot(t *testing.T, repo *repository.Repository, roots ...string) string {
	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{
		Name: "multi_source",
	})
	require.NoError(t, err)

	for _, root := range roots {
		imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{},
			"mock", map[string]string{"location": "mock://place"})
		require.NoError(t, err)
		mock := imp.(*ptesting.MockImporter)
		mock.FakeRoot = root
		mock.SetFiles([]ptesting.MockFile{
			ptesting.NewMockFile(root+"/file.txt", 0644, "hello"),
		})

		src, err := snapshot.NewSource(repo.AppContext(), imp)
		require.NoError(t, err)
		require.NoError(t, builder.Backup(src))
	}

	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, builder.Repository().RebuildState())

	return hex.EncodeToString(builder.Header.Identifier[:])
}

func TestOpenSourceByPathSingleSource(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	id := generateMultiSourceSnapshot(t, repo, "/srcA")

	t.Run("no path resolves to the importer root", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id)
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		require.Len(t, sel.SourceViews, 1)
		require.Equal(t, 0, sel.SourceViews[0].Index())
		require.Equal(t, "/srcA", sel.Subpath)
	})

	t.Run("relative path joins the importer root", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id+":file.txt")
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		require.Len(t, sel.SourceViews, 1)
		require.Equal(t, "/srcA/file.txt", sel.Subpath)
	})

	t.Run("absolute path is kept as is", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id+":/srcA/./file.txt")
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		require.Equal(t, "/srcA/file.txt", sel.Subpath)
	})

	t.Run("out of range source fails", func(t *testing.T) {
		_, err := locate.OpenSourceByPath(repo, id+"@1")
		require.Error(t, err)
	})
}

func TestOpenSourceByPathMultiSource(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	id := generateMultiSourceSnapshot(t, repo, "/srcA", "/srcB")

	t.Run("no source and no path selects every source", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id)
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		require.Len(t, sel.SourceViews, 2)
		require.Equal(t, 0, sel.SourceViews[0].Index())
		require.Equal(t, 1, sel.SourceViews[1].Index())
		require.Empty(t, sel.Subpath)
	})

	t.Run("a path without a source is refused", func(t *testing.T) {
		_, err := locate.OpenSourceByPath(repo, id+":file.txt")
		require.Error(t, err)
	})

	t.Run("relative path resolves against the selected source", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id+"@1:file.txt")
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		require.Len(t, sel.SourceViews, 1)
		require.Equal(t, 1, sel.SourceViews[0].Index())
		require.Equal(t, "/srcB/file.txt", sel.Subpath)
	})

	t.Run("selected source without path resolves to its root", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id+"@1")
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		require.Len(t, sel.SourceViews, 1)
		require.Equal(t, "/srcB", sel.Subpath)
	})

	t.Run("selected source can read its own filesystem", func(t *testing.T) {
		sel, err := locate.OpenSourceByPath(repo, id+"@1:file.txt")
		require.NoError(t, err)
		defer sel.Snapshot.Close()
		fs, err := sel.SourceViews[0].Filesystem()
		require.NoError(t, err)
		_, err = fs.GetEntry(sel.Subpath)
		require.NoError(t, err)
	})

	t.Run("out of range source fails", func(t *testing.T) {
		_, err := locate.OpenSourceByPath(repo, id+"@2")
		require.Error(t, err)
	})

	t.Run("invalid source fails", func(t *testing.T) {
		_, err := locate.OpenSourceByPath(repo, id+"@x")
		require.Error(t, err)
	})
}

func TestLocateSourceIndexes(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	roots := make([]string, 12)
	for i := range roots {
		roots[i] = fmt.Sprintf("/src%d", i)
	}
	multi := generateMultiSourceSnapshot(t, repo, roots...)
	single := generateMultiSourceSnapshot(t, repo, "/only")

	tests := []struct {
		name     string
		snapshot string
		prefix   string
		want     []string
	}{
		{name: "empty prefix lists every source", snapshot: multi, prefix: "", want: []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"}},
		{name: "prefix matches as text", snapshot: multi, prefix: "1", want: []string{"1", "10", "11"}},
		{name: "full index", snapshot: multi, prefix: "11", want: []string{"11"}},
		{name: "no source matches", snapshot: multi, prefix: "12", want: nil},
		{name: "non-numeric prefix", snapshot: multi, prefix: "x", want: nil},
		{name: "snapshot by short prefix", snapshot: multi[:8], prefix: "", want: []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"}},
		{name: "single source", snapshot: single, prefix: "", want: []string{"0"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := locate.LocateSourceIndexes(tt.prefix, repo, tt.snapshot)
			require.NoError(t, err)
			if len(tt.want) == 0 {
				require.Empty(t, got)
				return
			}
			require.Equal(t, tt.want, got)
		})
	}

	t.Run("unknown snapshot", func(t *testing.T) {
		_, err := locate.LocateSourceIndexes("", repo, "zz")
		require.Error(t, err)
	})
}
