package locate_test

import (
	"encoding/hex"
	"path"
	"testing"

	"github.com/PlakarKorp/kloset/locate"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

func TestLocateSnapshotByEmptyPrefix(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	files := []ptesting.MockFile{ptesting.NewMockFile("a.txt", 0644, "hello")}
	s1 := ptesting.GenerateSnapshot(t, repo, files)
	defer s1.Close()
	s2 := ptesting.GenerateSnapshot(t, repo, files)
	defer s2.Close()

	// The empty prefix matches every snapshot.
	_, err := locate.LocateSnapshotByPrefix(repo, "")
	require.ErrorContains(t, err, "missing snapshot ID")
}

func TestOpenSnapshotByPathErrorsAndRoots(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	files := []ptesting.MockFile{
		ptesting.NewMockDir("subdir"),
		ptesting.NewMockFile("subdir/a.txt", 0644, "hello"),
	}
	s := ptesting.GenerateSnapshot(t, repo, files)
	defer s.Close()

	id := s.Header.Identifier
	hexID := hex.EncodeToString(id[:])
	importDir := s.Header.GetSource(0).Importer.Directory

	_, _, err := locate.OpenSnapshotByPath(repo, "ffffffffnotthere:/subdir")
	require.Error(t, err)
	_, _, _, err = locate.OpenSnapshotByPathRelative(repo, "ffffffffnotthere:/subdir")
	require.Error(t, err)

	// A relative path is resolved against the importer directory.
	snap, root, err := locate.OpenSnapshotByPath(repo, hexID+":subdir/../subdir")
	require.NoError(t, err)
	defer snap.Close()
	require.Equal(t, path.Join(importDir, "subdir"), root)

	// An absolute path is used as is, with no relative part.
	snap2, root2, rel2, err := locate.OpenSnapshotByPathRelative(repo, hexID+":/abs/path/")
	require.NoError(t, err)
	defer snap2.Close()
	require.Equal(t, "/abs/path", root2)
	require.Equal(t, "", rel2)

	// No path at all: the snapshot root, relative ".".
	snap3, root3, rel3, err := locate.OpenSnapshotByPathRelative(repo, hexID)
	require.NoError(t, err)
	defer snap3.Close()
	require.Equal(t, path.Clean(importDir), root3)
	require.Equal(t, ".", rel3)
}
