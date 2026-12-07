package locate_test

import (
	"testing"

	"github.com/PlakarKorp/kloset/locate"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// A snapshot that cannot be loaded must make locating fail rather than
// silently vanish from the result.
func TestLocateUnreadableSnapshot(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := ptesting.GenerateSnapshot(t, repo, []ptesting.MockFile{
		ptesting.NewMockFile("a.txt", 0644, "hello"),
	})
	id := snap.Header.Identifier
	snap.Close()

	// Drop the snapshot's data and its cached header.
	packfiles, err := repo.GetPackfiles()
	require.NoError(t, err)
	require.NotEmpty(t, packfiles)
	for _, mac := range packfiles {
		require.NoError(t, repo.DeletePackfile(mac))
	}
	cache, err := repo.AppContext().GetCache().Repository(repo.Configuration().RepositoryID)
	require.NoError(t, err)
	require.NoError(t, cache.DelSnapshot(id))

	_, err = locate.LocateSnapshotIDs(repo, nil)
	require.Error(t, err)

	_, _, err = locate.Match(repo, nil)
	require.Error(t, err)
}
