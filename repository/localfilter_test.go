package repository_test

import (
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/repository/state"
	"github.com/PlakarKorp/kloset/resources"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/stretchr/testify/require"
)

func putTestDelta(t *testing.T, sc *caching.ScanCache, mac, pf objects.MAC) {
	t.Helper()
	de := state.DeltaEntry{
		Type:     resources.RT_CHUNK,
		Version:  versioning.GetCurrentVersion(resources.RT_CHUNK),
		Blob:     mac,
		Location: state.Location{Packfile: pf, Offset: 0, Length: 1},
	}
	require.NoError(t, sc.PutDelta(de.Type, de.Blob, pf, de.ToBytes()))
	pe := state.PackfileEntry{Packfile: pf, Timestamp: time.Now()}
	require.NoError(t, sc.PutPackfile(pf, pe.ToBytes()))
}

// A checkpoint merges the delta state into the local state and drops it from
// the writer. The local blob filter was built before that merge, so the
// writer must keep finding the merged blobs instead of trusting it.
func TestBlobFilterAcrossCheckpoint(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	tmpCacheDir, err := os.MkdirTemp("", "kloset-test-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpCacheDir)
	cacheManager := caching.NewManager(pebble.Constructor(tmpCacheDir))

	idA := objects.RandomMAC()
	cacheA, err := cacheManager.Scan(idA)
	require.NoError(t, err)
	defer cacheA.Close()

	rw := repo.NewRepositoryWriter(cacheA, idA, repository.DefaultType, "")
	require.True(t, rw.WaitDeltaFilter())

	var x, y objects.MAC
	_, err = rand.Read(x[:])
	require.NoError(t, err)
	_, err = rand.Read(y[:])
	require.NoError(t, err)

	putTestDelta(t, cacheA, x, objects.RandomMAC())
	require.True(t, rw.BlobExists(resources.RT_CHUNK, x))
	require.False(t, rw.BlobExists(resources.RT_CHUNK, y))

	idB := objects.RandomMAC()
	cacheB, err := cacheManager.Scan(idB)
	require.NoError(t, err)
	defer cacheB.Close()

	require.NoError(t, rw.RotateTransaction(cacheB, idA, idB))
	require.NoError(t, rw.MergeLocalStateWith(idA, cacheA))
	rw.RemoveTransaction(idA)

	require.True(t, rw.BlobExists(resources.RT_CHUNK, x), "blob merged at checkpoint not found")
	require.False(t, rw.BlobExists(resources.RT_CHUNK, y))

	require.NoError(t, rw.CommitTransaction(idB))
}

// The filter answers for the local state as it was when the writer was
// created, for the deltas the writer merged since, and stops answering once
// the writer commits.
func TestDeltaFilter(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	cacheManager := caching.NewManager(pebble.Constructor(t.TempDir()))
	t.Cleanup(func() { cacheManager.Close() })

	scan := func() (objects.MAC, *caching.ScanCache) {
		id := objects.RandomMAC()
		cache, err := cacheManager.Scan(id)
		require.NoError(t, err)
		t.Cleanup(func() { cache.Close() })
		return id, cache
	}

	before, merged, missing := objects.RandomMAC(), objects.RandomMAC(), objects.RandomMAC()

	// A previous writer leaves before in the local state.
	id0, cache0 := scan()
	rw0 := repo.NewRepositoryWriter(cache0, id0, repository.DefaultType, "")
	putTestDelta(t, cache0, before, objects.RandomMAC())
	require.NoError(t, rw0.MergeLocalStateWith(id0, cache0))
	require.NoError(t, rw0.CommitTransaction(id0))

	idA, cacheA := scan()
	rw := repo.NewRepositoryWriter(cacheA, idA, repository.DefaultType, "")
	require.True(t, rw.WaitDeltaFilter())
	require.False(t, rw.DeltaFilterLacks(resources.RT_CHUNK, before))
	require.True(t, rw.DeltaFilterLacks(resources.RT_CHUNK, missing))
	require.True(t, rw.DeltaFilterLacks(resources.RT_OBJECT, before), "type is part of the key")

	putTestDelta(t, cacheA, merged, objects.RandomMAC())
	idB, cacheB := scan()
	require.NoError(t, rw.RotateTransaction(cacheB, idA, idB))
	require.NoError(t, rw.MergeLocalStateWith(idA, cacheA))
	rw.RemoveTransaction(idA)
	require.False(t, rw.DeltaFilterLacks(resources.RT_CHUNK, merged), "merged delta state not retired")
	require.True(t, rw.DeltaFilterLacks(resources.RT_CHUNK, missing))

	require.NoError(t, rw.CommitTransaction(idB))
	require.False(t, rw.DeltaFilterLacks(resources.RT_CHUNK, missing), "filter trusted after commit")
}
