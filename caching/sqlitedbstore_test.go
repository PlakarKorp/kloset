package caching_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/caching"
	"github.com/stretchr/testify/require"
)

func TestSQLiteDBStorePutGetUpdate(t *testing.T) {
	dir := t.TempDir()
	store, err := caching.NewSQLiteDBStore[string, int](dir, "test.db")
	require.NoError(t, err)
	defer store.Close()

	node := &btree.Node[string, int, int]{
		Keys:   []string{"alpha", "beta"},
		Values: []int{1, 2},
	}

	idx, err := store.Put(node)
	require.NoError(t, err)
	require.Greater(t, idx, 0)

	retrieved, err := store.Get(idx)
	require.NoError(t, err)
	require.Equal(t, node.Keys, retrieved.Keys)
	require.Equal(t, node.Values, retrieved.Values)

	// Update the node
	retrieved.Values = []int{10, 20}
	require.NoError(t, store.Update(idx, retrieved))

	updated, err := store.Get(idx)
	require.NoError(t, err)
	require.Equal(t, []int{10, 20}, updated.Values)
}

func TestSQLiteDBStoreMultiplePuts(t *testing.T) {
	dir := t.TempDir()
	store, err := caching.NewSQLiteDBStore[int, string](dir, "multi.db")
	require.NoError(t, err)
	defer store.Close()

	var indices []int
	for i := 0; i < 5; i++ {
		node := &btree.Node[int, int, string]{
			Keys:   []int{i},
			Values: []string{"value"},
		}
		idx, err := store.Put(node)
		require.NoError(t, err)
		indices = append(indices, idx)
	}

	// All indices should be distinct
	seen := make(map[int]bool)
	for _, idx := range indices {
		require.False(t, seen[idx], "duplicate index %d", idx)
		seen[idx] = true
	}
}

func TestSQLiteDBStoreClose(t *testing.T) {
	dir := t.TempDir()
	store, err := caching.NewSQLiteDBStore[string, int](dir, "close.db")
	require.NoError(t, err)
	require.NoError(t, store.Close())
}

func TestSQLiteDBStorePutKeepsWALBounded(t *testing.T) {
	dir := t.TempDir()
	store, err := caching.NewSQLiteDBStore[string, []byte](dir, "wal.db")
	require.NoError(t, err)
	defer store.Close()

	node := &btree.Node[string, int, []byte]{}
	for i := 0; i < 50; i++ {
		node.Keys = append(node.Keys, fmt.Sprintf("/some/directory/file%04d", i))
		node.Values = append(node.Values, make([]byte, 400))
	}

	// About 45MB of nodes, ten times the WAL size at which SQLite
	// checkpoints by default.
	var ids []int
	for i := 0; i < 2000; i++ {
		node.Values[0] = []byte(fmt.Sprint(i))
		id, err := store.Put(node)
		require.NoError(t, err)
		ids = append(ids, id)
	}

	st, err := os.Stat(filepath.Join(dir, "wal.db-wal"))
	require.NoError(t, err)
	require.Less(t, st.Size(), int64(16<<20), "WAL is not checkpointed")

	for i, id := range ids {
		got, err := store.Get(id)
		require.NoError(t, err)
		require.Equal(t, []byte(fmt.Sprint(i)), got.Values[0])
	}
}
