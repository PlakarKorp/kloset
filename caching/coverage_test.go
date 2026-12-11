package caching_test

import (
	"errors"
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

var errCons = errors.New("constructor failed")

func failingConstructor(version, name, repoid string, opts caching.Option) (caching.Cache, error) {
	return nil, errCons
}

func TestManagerConstructorErrors(t *testing.T) {
	m := caching.NewManager(failingConstructor)
	defer m.Close()

	_, err := m.Repository(uuid.New())
	require.ErrorIs(t, err, errCons)

	_, err = m.Maintenance(uuid.New())
	require.ErrorIs(t, err, errCons)

	_, err = m.Scan(objects.MAC{1})
	require.ErrorIs(t, err, errCons)

	_, err = m.Check()
	require.ErrorIs(t, err, errCons)

	_, err = m.Packing()
	require.ErrorIs(t, err, errCons)
}

func TestManagerDoubleClose(t *testing.T) {
	m := caching.NewManager(pebble.Constructor(t.TempDir()))

	_, err := m.Repository(uuid.New())
	require.NoError(t, err)
	_, err = m.Maintenance(uuid.New())
	require.NoError(t, err)

	require.NoError(t, m.Close())
	require.NoError(t, m.Close())
}

func newRepoCache(t *testing.T) interface {
	GetLatestState() (objects.MAC, error)
	PutState(objects.MAC, []byte) error
	PutDeleted(uint8, objects.MAC, []byte) error
} {
	t.Helper()
	m := caching.NewManager(pebble.InMemoryConstructor())
	t.Cleanup(func() { m.Close() })
	c, err := m.Repository(uuid.New())
	require.NoError(t, err)
	return c
}

func TestRepositoryCacheGetLatestStateEmpty(t *testing.T) {
	c := newRepoCache(t)

	mac, err := c.GetLatestState()
	require.NoError(t, err)
	require.Equal(t, objects.NilMac, mac)
}

// PutDeleted / GetDeletedEntries are only meant for delta construction and
// must loudly refuse to be used against the local repository cache.
func TestRepositoryCacheDeletedEntriesPanic(t *testing.T) {
	m := caching.NewManager(pebble.InMemoryConstructor())
	defer m.Close()
	c, err := m.Repository(uuid.New())
	require.NoError(t, err)

	require.Panics(t, func() { c.PutDeleted(0, objects.MAC{1}, nil) })
	require.Panics(t, func() { c.GetDeletedEntries() })
}

func TestMaintenanceDeletePackfilesOnlyTouchesThatSnapshot(t *testing.T) {
	m := caching.NewManager(pebble.InMemoryConstructor())
	defer m.Close()
	c, err := m.Maintenance(uuid.New())
	require.NoError(t, err)

	snapA, snapB := objects.MAC{0xa}, objects.MAC{0xb}
	packA, packB := objects.MAC{0x1}, objects.MAC{0x2}
	require.NoError(t, c.PutPackfile(snapA, packA))
	require.NoError(t, c.PutPackfile(snapB, packB))

	require.NoError(t, c.DeleletePackfiles(snapA))
	require.False(t, c.HasPackfile(packA))
	require.True(t, c.HasPackfile(packB), "other snapshots' packfiles must survive")
}

func TestSQLStateGetDelta(t *testing.T) {
	st := newSQLState(t)
	defer st.Close()

	blob, other := objects.MAC{0x01}, objects.MAC{0x09}
	packA, packB := objects.MAC{0xa}, objects.MAC{0xb}

	inTx(t, st, func(tx *caching.SQLStateTx) error {
		if err := tx.PutDelta(resources.RT_CHUNK, blob, packA, 1, 10); err != nil {
			return err
		}
		if err := tx.PutDelta(resources.RT_CHUNK, blob, packB, 2, 20); err != nil {
			return err
		}
		// same MAC, different type: must not show up
		if err := tx.PutDelta(resources.RT_OBJECT, blob, packA, 3, 30); err != nil {
			return err
		}
		return tx.PutDelta(resources.RT_CHUNK, other, packA, 4, 40)
	})

	got := map[objects.MAC]caching.Blob{}
	for b, err := range st.GetDelta(resources.RT_CHUNK, blob) {
		require.NoError(t, err)
		got[b.Packfile] = b
	}
	require.Equal(t, map[objects.MAC]caching.Blob{
		packA: {MAC: blob, Type: resources.RT_CHUNK, Packfile: packA, Offset: 1, Length: 10},
		packB: {MAC: blob, Type: resources.RT_CHUNK, Packfile: packB, Offset: 2, Length: 20},
	}, got)

	for range st.GetDelta(resources.RT_CHUNK, objects.MAC{0x42}) {
		t.Fatal("unknown blob must yield nothing")
	}
}

// A packfile placeholder created by a delta gets its state and timestamp from
// the first PutPackfile; a later PutPackfile must not overwrite them.
func TestSQLStatePutPackfileFirstWriterWins(t *testing.T) {
	st := newSQLState(t)
	defer st.Close()

	pack := objects.MAC{0xa}
	s1, s2 := objects.MAC{0x1}, objects.MAC{0x2}

	inTx(t, st, func(tx *caching.SQLStateTx) error {
		if err := tx.PutDelta(resources.RT_CHUNK, objects.MAC{0x5}, pack, 0, 1); err != nil {
			return err
		}
		return tx.PutPackfile(pack, s1, time.Unix(0, 1))
	})
	inTx(t, st, func(tx *caching.SQLStateTx) error { return tx.PutPackfile(pack, s2, time.Unix(0, 2)) })

	n := 0
	for p, err := range st.GetPackfiles() {
		require.NoError(t, err)
		require.Equal(t, s1, p.State)
		require.Equal(t, int64(1), p.Timestamp.UnixNano())
		n++
	}
	require.Equal(t, 1, n)
}

func TestMaintenanceGetPackfilesFiltersBySnapshot(t *testing.T) {
	m := caching.NewManager(pebble.InMemoryConstructor())
	defer m.Close()
	c, err := m.Maintenance(uuid.New())
	require.NoError(t, err)

	snapA, snapB := objects.MAC{0xa}, objects.MAC{0xb}
	packA, packB := objects.MAC{0x1}, objects.MAC{0x2}
	require.NoError(t, c.PutPackfile(snapA, packA))
	require.NoError(t, c.PutPackfile(snapB, packB))

	var got []objects.MAC
	for p := range c.GetPackfiles(snapA) {
		got = append(got, p)
	}
	require.Equal(t, []objects.MAC{packA}, got)
}

func TestMaintenanceDeletePackfilesKeepsSnapshotMarker(t *testing.T) {
	m := caching.NewManager(pebble.InMemoryConstructor())
	defer m.Close()
	c, err := m.Maintenance(uuid.New())
	require.NoError(t, err)

	snap := objects.MAC{0xa}
	require.NoError(t, c.PutSnapshot(snap, nil))
	require.NoError(t, c.PutPackfile(snap, objects.MAC{0x1}))

	require.NoError(t, c.DeleletePackfiles(snap))
	ok, err := c.HasSnapshot(snap)
	require.NoError(t, err)
	require.True(t, ok)
}
