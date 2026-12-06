package btree_test

import (
	"cmp"
	"errors"
	"testing"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/stretchr/testify/require"
)

func TestInMemoryStoreMissingNode(t *testing.T) {
	var st btree.InMemoryStore[string, int]

	_, err := st.Get(0)
	require.Error(t, err)

	require.Error(t, st.Update(0, &btree.Node[string, int, int]{}))
}

// Put stores a copy: later changes to the caller's node must not leak into
// the store until Update is called.
func TestInMemoryStorePutCopies(t *testing.T) {
	var st btree.InMemoryStore[string, int]

	n := &btree.Node[string, int, int]{Keys: []string{"a"}, Values: []int{1}}
	ptr, err := st.Put(n)
	require.NoError(t, err)

	n.Keys[0] = "mutated"
	n.Values[0] = 42

	got, err := st.Get(ptr)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, got.Keys)
	require.Equal(t, []int{1}, got.Values)

	require.NoError(t, st.Update(ptr, n))
	got, err = st.Get(ptr)
	require.NoError(t, err)
	require.Equal(t, []string{"mutated"}, got.Keys)
	require.NoError(t, st.Close())
}

// A failing backing store must surface as an Insert error, not be ignored.
func TestInsertSurfacesStoreErrors(t *testing.T) {
	boom := errors.New("store failed")

	t.Run("Put", func(t *testing.T) {
		st := &btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New[rune, int, int](st, cmp.Compare, 3)
		require.NoError(t, err)
		st.PutFn = func(*btree.Node[rune, int, int]) (int, error) { return 0, boom }

		var ierr error
		for i, k := range "abcdefghij" {
			if ierr = tree.Insert(k, i); ierr != nil {
				break
			}
		}
		require.ErrorIs(t, ierr, boom)
	})

	t.Run("Update", func(t *testing.T) {
		st := &btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New[rune, int, int](st, cmp.Compare, 3)
		require.NoError(t, err)
		st.UpdateFn = func(int, *btree.Node[rune, int, int]) error { return boom }

		var ierr error
		for i, k := range "abcdefghijklmnopqrstuvwxyz" {
			if ierr = tree.Insert(k, i); ierr != nil {
				break
			}
		}
		require.ErrorIs(t, ierr, boom)
	})
}

func TestPersistSurfacesStoreErrors(t *testing.T) {
	boom := errors.New("store failed")
	conv := func(v int) (int, error) { return v, nil }

	src := &btree.InMemoryStore_t[rune, int]{}
	tree := buildTreeRunes(t, src, 3, []rune("abcdefghijklmnop"))
	require.NoError(t, tree.Close())

	t.Run("RootUnreadable", func(t *testing.T) {
		broken := &btree.InMemoryStore_t[rune, int]{GetFn: func(int) (*btree.Node[rune, int, int], error) { return nil, boom }}
		reopened, err := btree.FromStorage[rune, int, int](tree.Root, broken, cmp.Compare, 3)
		if err != nil {
			require.ErrorIs(t, err, boom)
			return
		}
		var dst btree.InMemoryStore[rune, int]
		_, err = btree.Persist[rune, int, int, int, int](reopened, &dst, conv)
		require.ErrorIs(t, err, boom)
	})

	t.Run("ChildUnreadable", func(t *testing.T) {
		broken := &btree.InMemoryStore_t[rune, int]{}
		broken.GetFn = func(ptr int) (*btree.Node[rune, int, int], error) {
			if ptr == tree.Root {
				return src.Get(ptr)
			}
			return nil, boom
		}
		reopened, err := btree.FromStorage[rune, int, int](tree.Root, broken, cmp.Compare, 3)
		require.NoError(t, err)

		var dst btree.InMemoryStore[rune, int]
		_, err = btree.Persist[rune, int, int, int, int](reopened, &dst, conv)
		require.ErrorIs(t, err, boom)
	})

	t.Run("DestinationPutFails", func(t *testing.T) {
		reopened, err := btree.FromStorage[rune, int, int](tree.Root, src, cmp.Compare, 3)
		require.NoError(t, err)

		dst := &btree.InMemoryStore_t[rune, int]{PutFn: func(*btree.Node[rune, int, int]) (int, error) { return 0, boom }}
		_, err = btree.Persist[rune, int, int, int, int](reopened, dst, conv)
		require.ErrorIs(t, err, boom)
	})
}
