package caching

import (
	"database/sql"
	"errors"
	"iter"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/stretchr/testify/require"
)

func TestMacScanner(t *testing.T) {
	var mac objects.MAC

	want := objects.MAC{0x01, 0x02, 0x03}
	require.NoError(t, macScanner{&mac}.Scan(want[:]))
	require.Equal(t, want, mac)

	require.ErrorContains(t, macScanner{&mac}.Scan("not bytes"), "incompatible type")
	require.ErrorContains(t, macScanner{&mac}.Scan([]byte{1, 2, 3}), "wrong length")
	require.Equal(t, want, mac, "a failed scan must not clobber the destination")
}

func newInternalSQLState(t *testing.T) *SQLState {
	t.Helper()
	st, err := NewSQLState(t.TempDir(), false)
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	return st
}

// Rows whose MAC column is not a valid MAC are reported as errors while the
// iteration keeps going, so valid rows are still returned.
func TestSQLStateCorruptRowsYieldErrors(t *testing.T) {
	st := newInternalSQLState(t)

	goodBlob, goodPack, state := objects.MAC{0x01}, objects.MAC{0x02}, objects.MAC{0x03}
	tx, err := st.Begin()
	require.NoError(t, err)
	require.NoError(t, tx.PutDelta(resources.RT_CHUNK, goodBlob, goodPack, 1, 2))
	require.NoError(t, tx.PutPackfile(goodPack, state, time.Unix(0, 42)))
	require.NoError(t, tx.PutColoured(resources.RT_CHUNK, goodBlob, time.Unix(0, 42)))
	require.NoError(t, tx.Commit())

	// Corrupt entries: MACs that are too short.
	_, err = st.db.Exec("INSERT INTO packfiles(mac, state, timestamp) VALUES(?, ?, ?)", []byte{0xde, 0xad}, []byte{0xbe}, 1)
	require.NoError(t, err)
	var badPackID int64
	require.NoError(t, st.db.QueryRow("SELECT id FROM packfiles WHERE mac = ?", []byte{0xde, 0xad}).Scan(&badPackID))
	_, err = st.db.Exec("INSERT INTO deltas(mac, type, packfile_id, offset, length) VALUES(?, ?, ?, 0, 0)", []byte{0x01}, int64(resources.RT_CHUNK), badPackID)
	require.NoError(t, err)
	_, err = st.db.Exec("INSERT INTO coloured(mac, type, timestamp) VALUES(?, ?, ?)", []byte{0x01}, int(resources.RT_CHUNK), 1)
	require.NoError(t, err)
	_, err = st.db.Exec("INSERT INTO states(mac, payload) VALUES(?, ?)", []byte{0x01}, []byte("x"))
	require.NoError(t, err)

	var nerr, nok int
	for b, err := range st.GetDeltas() {
		if err != nil {
			nerr++
			continue
		}
		nok++
		require.Equal(t, goodBlob, b.MAC)
	}
	require.Equal(t, 1, nerr)
	require.Equal(t, 1, nok)

	nerr, nok = 0, 0
	for c, err := range st.GetColouredEntries() {
		if err != nil {
			nerr++
			continue
		}
		nok++
		require.Equal(t, goodBlob, c.MAC)
	}
	require.Equal(t, 1, nerr)
	require.Equal(t, 1, nok)

	nerr, nok = 0, 0
	for p, err := range st.GetPackfiles() {
		if err != nil {
			nerr++
			continue
		}
		nok++
		require.Equal(t, goodPack, p.MAC)
	}
	require.Equal(t, 1, nerr)
	require.Equal(t, 1, nok)

	_, err = st.GetStates()
	require.Error(t, err)

	// The latest state is the corrupted one.
	_, err = st.GetLatestState()
	require.Error(t, err)

	// A consumer stopping on the first error must not see anything else.
	for _, err := range st.GetDeltas() {
		require.Error(t, err)
		break
	}
	for _, err := range st.GetColouredEntries() {
		require.Error(t, err)
		break
	}
	for _, err := range st.GetPackfiles() {
		require.Error(t, err)
		break
	}
}

func TestSQLStateIterationEarlyBreak(t *testing.T) {
	st := newInternalSQLState(t)

	tx, err := st.Begin()
	require.NoError(t, err)
	for i := byte(1); i <= 3; i++ {
		require.NoError(t, tx.PutDelta(resources.RT_CHUNK, objects.MAC{i}, objects.MAC{0xff, i}, 0, 1))
		require.NoError(t, tx.PutPackfile(objects.MAC{0xff, i}, objects.MAC{0xee}, time.Now()))
		require.NoError(t, tx.PutColoured(resources.RT_CHUNK, objects.MAC{i}, time.Now()))
	}
	require.NoError(t, tx.Commit())

	n := 0
	for range st.GetDeltas() {
		n++
		break
	}
	for range st.GetColouredEntries() {
		n++
		break
	}
	for range st.GetPackfiles() {
		n++
		break
	}
	require.Equal(t, 3, n)
}

func TestSQLStateClosedErrors(t *testing.T) {
	st, err := NewSQLState(t.TempDir(), false)
	require.NoError(t, err)
	require.NoError(t, st.Close())

	_, err = st.Begin()
	require.Error(t, err)

	_, err = st.GetState(objects.MAC{1})
	require.Error(t, err)
	require.False(t, errors.Is(err, sql.ErrNoRows))

	_, err = st.GetLatestState()
	require.Error(t, err)

	_, err = st.GetStates()
	require.Error(t, err)

	_, err = st.HasColoured(resources.RT_CHUNK, objects.MAC{1})
	require.Error(t, err)

	_, err = st.HasPackfile(objects.MAC{1})
	require.Error(t, err)

	_, _, err = st.GetConfiguration("k")
	require.Error(t, err)

	expectErr := func(name string, seq func(func(error) bool)) {
		t.Helper()
		n := 0
		seq(func(err error) bool {
			require.Error(t, err, name)
			n++
			return true
		})
		require.Equal(t, 1, n, name)
	}
	expectErr("deltas", func(y func(error) bool) {
		for _, err := range st.GetDeltas() {
			if !y(err) {
				return
			}
		}
	})
	expectErr("delta", func(y func(error) bool) {
		for _, err := range st.GetDelta(resources.RT_CHUNK, objects.MAC{1}) {
			if !y(err) {
				return
			}
		}
	})
	expectErr("coloured", func(y func(error) bool) {
		for _, err := range st.GetColouredEntries() {
			if !y(err) {
				return
			}
		}
	})
	expectErr("packfiles", func(y func(error) bool) {
		for _, err := range st.GetPackfiles() {
			if !y(err) {
				return
			}
		}
	})
}

func TestSQLStateTxClosedErrors(t *testing.T) {
	st := newInternalSQLState(t)

	tx, err := st.Begin()
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())

	_, err = tx.HasState(objects.MAC{1})
	require.Error(t, err)
	require.Error(t, tx.PutDelta(resources.RT_CHUNK, objects.MAC{1}, objects.MAC{2}, 0, 0))
	require.Error(t, tx.Commit())
}

func TestNewSQLStateInvalidPath(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0600))

	_, err := NewSQLState(file, false)
	require.Error(t, err)
}

func TestSQLStateGetStateMissing(t *testing.T) {
	st := newInternalSQLState(t)

	_, err := st.GetState(objects.MAC{1})
	require.ErrorIs(t, err, sql.ErrNoRows)
}

// The repository cache batch must write deltas with the same key layout as
// the direct path, so that they can be read back with GetDelta.
func TestRepoBatchPutDelta(t *testing.T) {
	cache := newTestRepositoryCache(t)

	blob, pack := objects.MAC{0x01}, objects.MAC{0x02}
	b := &repoBatch{cache.cache.NewBatch()}
	require.NoError(t, b.PutDelta(resources.RT_CHUNK, blob, pack, []byte("data")))
	require.Equal(t, uint32(1), b.Count())
	require.NoError(t, b.Commit())

	n := 0
	for mac, data := range cache.GetDelta(resources.RT_CHUNK, blob) {
		require.Equal(t, pack, mac)
		require.Equal(t, []byte("data"), data)
		n++
	}
	require.Equal(t, 1, n)
}

func TestSQLiteDBStoreErrors(t *testing.T) {
	store, err := NewSQLiteDBStore[string, int](t.TempDir(), "test.db")
	require.NoError(t, err)

	_, err = store.Get(12345)
	require.ErrorIs(t, err, sql.ErrNoRows)

	// A corrupted node must be reported, not decoded into garbage.
	_, err = store.db.Exec("INSERT INTO dbstore(id, node) VALUES(?, ?)", 7, []byte{0xc1})
	require.NoError(t, err)
	_, err = store.Get(7)
	require.Error(t, err)

	require.NoError(t, store.Close())

	node := &btree.Node[string, int, int]{Keys: []string{"a"}, Values: []int{1}}
	_, err = store.Put(node)
	require.Error(t, err)
	require.Error(t, store.Update(1, node))
}

func TestNewSQLiteDBStoreInvalidPath(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0600))

	_, err := NewSQLiteDBStore[string, int](file, "test.db")
	require.Error(t, err)
}

// memCache is a minimal in-memory Cache, the pebble backend can't be used from
// inside the package (import cycle).
type memCache struct{ m map[string][]byte }

type memBatch struct {
	c   *memCache
	ops map[string][]byte
}

func (c *memCache) Put(k, v []byte) error { c.m[string(k)] = append([]byte(nil), v...); return nil }
func (c *memCache) Has(k []byte) (bool, error) {
	_, ok := c.m[string(k)]
	return ok, nil
}
func (c *memCache) Get(k []byte) ([]byte, error) { return c.m[string(k)], nil }
func (c *memCache) Delete(k []byte) error        { delete(c.m, string(k)); return nil }
func (c *memCache) Close() error                 { return nil }
func (c *memCache) NewBatch() Batch              { return &memBatch{c, map[string][]byte{}} }
func (c *memCache) Scan(prefix []byte, reverse bool) iter.Seq2[[]byte, []byte] {
	return func(yield func([]byte, []byte) bool) {
		keys := slices.Sorted(maps.Keys(c.m))
		if reverse {
			slices.Reverse(keys)
		}
		for _, k := range keys {
			if strings.HasPrefix(k, string(prefix)) {
				if !yield([]byte(k), c.m[k]) {
					return
				}
			}
		}
	}
}

func (b *memBatch) Put(k, v []byte) error { b.ops[string(k)] = v; return nil }
func (b *memBatch) Count() uint32         { return uint32(len(b.ops)) }
func (b *memBatch) Commit() error {
	for k, v := range b.ops {
		b.c.m[k] = v
	}
	return nil
}

func newTestRepositoryCache(t *testing.T) *_RepositoryCache {
	t.Helper()
	cons := func(version, name, repoid string, opts Option) (Cache, error) {
		return &memCache{m: map[string][]byte{}}, nil
	}
	c, err := newRepositoryCache(cons, [16]byte{})
	require.NoError(t, err)
	return c
}
