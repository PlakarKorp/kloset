package btree_test

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"testing/iotest"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/iterator"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestNew(t *testing.T) {
	t.Run("Storage Nil", func(t *testing.T) {
		empty, err := btree.New[rune, int, string](nil, cmp.Compare, 3)
		require.ErrorIs(t, err, btree.ErrStore)
		require.Nil(t, empty)
	})

	t.Run("Invalid Order", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, string]{}
		empty, err := btree.New(&storage, cmp.Compare, 1)
		require.ErrorIs(t, err, btree.ErrOrder)
		require.Nil(t, empty)
	})

	t.Run("NewFails_BecauseStoreFails", func(t *testing.T) {
		putErr := errors.New("Store.Put() failed")
		storage := btree.InMemoryStore_t[rune, string]{}
		storage.PutFn = func(*btree.Node[rune, int, string]) (int, error) {
			return 0, putErr
		}
		empty, err := btree.New(&storage, cmp.Compare, 5)
		require.ErrorIs(t, err, putErr)
		require.Nil(t, empty)
	})
}

func TestFromStorage(t *testing.T) {
	t.Run("Storage Nil", func(t *testing.T) {
		tree, err := btree.FromStorage[rune, int, string](42, nil, cmp.Compare, 3)
		require.ErrorIs(t, err, btree.ErrStore)
		require.Nil(t, tree)
	})

	t.Run("Invalid Order", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, string]{}
		tree, err := btree.FromStorage[rune, int, string](42, &storage, cmp.Compare, 2)
		require.ErrorIs(t, err, btree.ErrOrder)
		require.Nil(t, tree)
	})

	t.Run("Empty Storage", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, string]{}
		tree, err := btree.FromStorage[rune, int, string](42, &storage, cmp.Compare, 3)
		require.NoError(t, err)
		require.NotNil(t, tree)
		require.Equal(t, 42, tree.Root)
		require.Equal(t, 3, tree.Order)
	})
}

func TestDeserialize(t *testing.T) {
	t.Run("Reader Nil", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, string]{}
		require.Panics(t, func() {
			btree.Deserialize(nil, &storage, cmp.Compare)
		})
	})

	t.Run("Invalid Reader", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, string]{}
		rd := iotest.ErrReader(io.ErrUnexpectedEOF)

		tree, err := btree.Deserialize(rd, &storage, cmp.Compare)

		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Nil(t, tree)
	})

	t.Run("Invalid Byte Encoding", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, string]{}

		rd := bytes.NewReader([]byte{0x00, 0x01, 0x02})
		tree, err := btree.Deserialize(rd, &storage, cmp.Compare)

		require.Error(t, err)
		require.Nil(t, tree)
	})

	t.Run("Invalid Order", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		payload := struct {
			Root  int
			Order int
		}{
			Root:  123,
			Order: 2,
		}

		var buf bytes.Buffer
		enc := msgpack.NewEncoder(&buf)
		err := enc.Encode(&payload)
		require.NoError(t, err)

		_, err = btree.Deserialize(&buf, &storage, cmp.Compare)
		require.ErrorIs(t, err, btree.ErrOrder)
	})

	t.Run("Valid Deserialize", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		payload := struct {
			Root  int
			Order int
		}{
			Root:  123,
			Order: 3,
		}

		var buf bytes.Buffer
		enc := msgpack.NewEncoder(&buf)
		err := enc.Encode(&payload)
		require.NoError(t, err)

		tree, err := btree.Deserialize(&buf, &storage, cmp.Compare)
		require.NoError(t, err)
		require.NotNil(t, tree)
		require.Equal(t, payload.Root, tree.Root)
		require.Equal(t, payload.Order, tree.Order)
	})
}

func TestInsert(t *testing.T) {
	// lookupInStore does a minimal Btree lookup by walking through nodes in
	// the cache using store.Get().
	// Tests intentionally do not use tree.Find(): not tested at this point
	lookupInStore := func(
		t *testing.T,
		tree *btree.BTree[rune, int, int],
		store interface {
			Get(int) (*btree.Node[rune, int, int], error)
		},
		compare func(rune, rune) int,
		key rune,
	) (val int, ok bool) {
		t.Helper()

		ptr := tree.Root
		for {
			node, err := store.Get(ptr)
			if err != nil {
				t.Logf("store.Get(%d) failed: %v", ptr, err)
				return -1, false
			}

			// Leaf: search key in Keys, return corresponding value.
			if len(node.Values) == len(node.Keys) {
				idx, found := slices.BinarySearchFunc(node.Keys, key, compare)
				if !found {
					return -1, false
				}
				return node.Values[idx], true
			}

			if len(node.Pointers) != len(node.Keys)+1 {
				t.Logf("invalid internal node: keys=%d pointers=%d", len(node.Keys), len(node.Pointers))
				return -1, false
			}

			// Internal node
			idx, found := slices.BinarySearchFunc(node.Keys, key, compare)
			if found {
				idx++
			}
			ptr = node.Pointers[idx]
		}
	}

	t.Run("InsertNewKey_persistsInLeaf", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		err = tree.Insert('k', 11)
		require.NoError(t, err)

		v, ok := lookupInStore(t, tree, &storage, cmp.Compare, 'k')
		require.True(t, ok)
		require.Equal(t, 11, v)
	})

	t.Run("InsertDuplicate_andDoesNotOverwrite", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		err = tree.Insert('k', 1)
		require.NoError(t, err)

		err = tree.Insert('k', 2)
		require.ErrorIs(t, err, btree.ErrExists)

		v, ok := lookupInStore(t, tree, &storage, cmp.Compare, 'k')
		require.True(t, ok)
		require.Equal(t, 1, v)
	})

	t.Run("InsertManyKeys_triggersSplits_butAllKeysPresent", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 4)
		require.NoError(t, err)

		const n = 1550
		base := rune(0)
		for i := range n {
			k := base + rune(i)
			err = tree.Insert(k, i)
			require.NoError(t, err)
		}

		for i := range n {
			k := base + rune(i)
			v, ok := lookupInStore(t, tree, &storage, cmp.Compare, k)
			require.True(t, ok)
			require.Equal(t, i, v)
		}
	})

	t.Run("InsertFails_BecauseStoreGetFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		getErr := errors.New("Store.Get() failed")
		storage.GetFn = func(ptr int) (*btree.Node[rune, int, int], error) {
			return nil, getErr
		}

		err = tree.Insert('x', 99)
		require.ErrorIs(t, err, getErr)
	})

	t.Run("InsertFails_BecauseStorePutFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		for _, k := range []rune{'a', 'b', 'c', 'd', 'e', 'f'} {
			require.NoError(t, tree.Insert(k, int(k)))
		}

		putErr := errors.New("Store.Put() failed")
		storage.PutFn = func(*btree.Node[rune, int, int]) (int, error) {
			return 0, putErr
		}
		err = tree.Insert('x', 99)
		require.ErrorIs(t, err, putErr)
	})
}

func TestClose(t *testing.T) {
	t.Run("Close_Twice", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, _ := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, tree.Close())
		require.NoError(t, tree.Close())
	})

	t.Run("EmptyTree", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)
		require.NoError(t, tree.Close())
	})

	t.Run("Close_AfterInsert", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))
		require.NoError(t, tree.Close())
	})

	t.Run("Close_Fails_WhenStoreCloseFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))

		closeErr := errors.New("Store.Close() failed")
		storage.CloseFn = func() error { return closeErr }

		err = tree.Close()
		require.ErrorIs(t, err, closeErr)
	})

	t.Run("Close_Fails_BecauseStoreUpdateFailsOnFlush", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))

		flushErr := errors.New("Store.Update() failed")
		storage.UpdateFn = func(ptr int, n *btree.Node[rune, int, int]) error {
			return flushErr
		}
		require.ErrorIs(t, tree.Close(), flushErr)
	})
}

func TestFind(t *testing.T) {
	t.Run("EmptyTree", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		_, found, err := tree.Find('a')
		require.NoError(t, err)
		require.False(t, found)
	})

	t.Run("Find_MatchValues_AfterInsert", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('k', 11))

		v, found, err := tree.Find('k')
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, 11, v)
	})

	t.Run("MissingKeyNotFound", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))
		require.NoError(t, tree.Insert('z', 26))

		_, found, err := tree.Find('A')
		require.NoError(t, err)
		require.False(t, found)
	})

	t.Run("FindAllInsertedKeys", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		alphabet := []rune("abcdefghijklmnopqrstuvwxyz")
		for i, r := range alphabet {
			require.NoError(t, tree.Insert(r, i))
		}

		for i, r := range alphabet {
			v, found, err := tree.Find(r)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, i, v)
		}

		slices.Reverse(alphabet)
		lastIdx := len(alphabet) - 1
		for i, r := range alphabet {
			v, found, err := tree.Find(r)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, lastIdx-i, v)
		}
	})

	t.Run("FindFails_BecauseStoreFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)
		require.NoError(t, tree.Insert('a', 1))

		// New Tree with an empty cache in order to get store.Get() called
		fresh, err := btree.FromStorage[rune, int, int](tree.Root, &storage, cmp.Compare, 3)
		require.NoError(t, err)

		getErr := errors.New("Store.Get() failed")
		call := 0
		storage.GetFn = func(int) (*btree.Node[rune, int, int], error) {
			call++
			return nil, getErr
		}

		_, _, err = fresh.Find('a')
		require.Equal(t, call, 1)
		require.ErrorIs(t, err, getErr)
	})
}

func TestUpdate(t *testing.T) {
	t.Run("UpdateNewKey_InsertInLeaf", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		err = tree.Update('k', 11)
		require.NoError(t, err)

		v, found, err := tree.Find('k')
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, 11, v)
	})

	t.Run("UpdateSameKey_Overwrite", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		err = tree.Update('k', 1)
		require.NoError(t, err)
		err = tree.Update('k', 2)
		require.NoError(t, err)

		v, found, err := tree.Find('k')
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, 2, v)
	})

	t.Run("UpdateManyKeys_triggersSplits_butAllKeysPresent", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 4)
		require.NoError(t, err)

		const n = 1550
		const upN = 450
		base := rune(0)
		for i := range n {
			k := base + rune(i)
			err = tree.Insert(k, i)
			require.NoError(t, err)
		}

		for i := range n {
			k := base + rune(i) + upN
			err = tree.Update(k, i)
			require.NoError(t, err)
		}

		for i := range n {
			k := base + rune(i) + upN
			v, found, err := tree.Find(k)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, i, v)
		}
	})

	t.Run("UpdateFails_BecauseStoreGetFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		getErr := errors.New("Store.Get() failed")
		storage.GetFn = func(ptr int) (*btree.Node[rune, int, int], error) {
			return nil, getErr
		}

		err = tree.Update('x', 99)
		require.ErrorIs(t, err, getErr)
	})

	t.Run("UpdateFails_BecauseStorePutFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		for _, k := range []rune{'a', 'b', 'c', 'd', 'e', 'f'} {
			require.NoError(t, tree.Insert(k, int(k)))
		}

		putErr := errors.New("Store.Put() failed")
		storage.PutFn = func(*btree.Node[rune, int, int]) (int, error) {
			return 0, putErr
		}
		err = tree.Update('x', 99)
		require.ErrorIs(t, err, putErr)
	})

	t.Run("UpdateThenClose", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))
		require.NoError(t, tree.Update('a', 2))
		require.NoError(t, tree.Close())
	})

	t.Run("UpdateFails_BecauseStoreUpdateFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))
		require.NoError(t, tree.Update('a', 2))

		updateErr := errors.New("Store.Update() failed")
		storage.UpdateFn = func(ptr int, n *btree.Node[rune, int, int]) error {
			return updateErr
		}

		err = tree.Close()
		require.ErrorIs(t, err, updateErr)
	})
}

func TestDelete(t *testing.T) {
	alphabet := []rune("abcdefghijklmnopqrstuvwxyz")

	// requireContents checks that every read path agrees that, out of all,
	// the tree holds exactly want. The value of each key is its rune.
	requireContents := func(t *testing.T, tree *btree.BTree[rune, int, int], all, want []rune) {
		t.Helper()

		requireScan := func(it iterator.Iterator[rune, int], err error, want []rune, msg string) {
			t.Helper()
			require.NoError(t, err, msg)
			got := []rune{}
			for it.Next() {
				k, v := it.Current()
				require.Equal(t, int(k), v, msg)
				got = append(got, k)
			}
			require.NoError(t, it.Err(), msg)
			require.Equal(t, string(want), string(got), msg)
		}

		for _, k := range all {
			v, found, err := tree.Find(k)
			require.NoError(t, err)
			require.Equal(t, slices.Contains(want, k), found, "Find(%q)", k)
			if found {
				require.Equal(t, int(k), v)
			}

			from, _ := slices.BinarySearch(want, k)
			it, err := tree.ScanFrom(k)
			requireScan(it, err, want[from:], "ScanFrom "+string(k))
		}

		it, err := tree.ScanAll()
		requireScan(it, err, want, "ScanAll")

		reversed := slices.Clone(want)
		slices.Reverse(reversed)
		it, err = tree.ScanAllReverse()
		requireScan(it, err, reversed, "ScanAllReverse")
	}

	build := func(t *testing.T, storage *btree.InMemoryStore_t[rune, int], order int, keys []rune) *btree.BTree[rune, int, int] {
		t.Helper()
		tree, err := btree.New(storage, cmp.Compare, order)
		require.NoError(t, err)
		for _, k := range keys {
			require.NoError(t, tree.Insert(k, int(k)))
		}
		return tree
	}

	without := func(keys []rune, k rune) []rune {
		return slices.DeleteFunc(slices.Clone(keys), func(r rune) bool { return r == k })
	}

	// Covers the first and last keys of leaves, and the keys that also
	// are separators in internal nodes.
	t.Run("DeleteAnySingleKey", func(t *testing.T) {
		for _, order := range []int{3, 4, 5, 50} {
			for _, k := range alphabet {
				storage := btree.InMemoryStore_t[rune, int]{}
				tree := build(t, &storage, order, alphabet)

				require.NoError(t, tree.Delete(k))
				require.Equal(t, len(alphabet)-1, tree.Count)
				requireContents(t, tree, alphabet, without(alphabet, k))
			}
		}
	})

	// Empties leaves from the start, the end and the middle.
	t.Run("DeleteAllKeys", func(t *testing.T) {
		descending := slices.Clone(alphabet)
		slices.Reverse(descending)
		shuffled := slices.Clone(alphabet)
		rand.New(rand.NewPCG(1, 2)).Shuffle(len(shuffled), func(i, j int) {
			shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
		})

		for _, tc := range []struct {
			name string
			keys []rune
		}{
			{"Ascending", alphabet},
			{"Descending", descending},
			{"MiddleFirst", slices.Concat(alphabet[8:18], alphabet[:8], alphabet[18:])},
			{"Shuffled", shuffled},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for _, order := range []int{3, 4, 5, 50} {
					storage := btree.InMemoryStore_t[rune, int]{}
					tree := build(t, &storage, order, alphabet)

					want := alphabet
					for _, k := range tc.keys {
						require.NoError(t, tree.Delete(k))
						want = without(want, k)
						require.Equal(t, len(want), tree.Count)
						requireContents(t, tree, alphabet, want)
					}
				}
			})
		}
	})

	t.Run("ReinsertAfterDelete", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree := build(t, &storage, 3, alphabet)

		for _, k := range alphabet {
			require.NoError(t, tree.Delete(k))
		}
		for i, k := range alphabet {
			require.NoError(t, tree.Insert(k, int(k)))
			require.ErrorIs(t, tree.Insert(k, 0), btree.ErrExists)
			require.Equal(t, i+1, tree.Count)
			requireContents(t, tree, alphabet, alphabet[:i+1])
		}
	})

	// Whether a missing key is an error is not asserted, only that the
	// tree is left untouched.
	t.Run("DeleteMissingKey_LeavesTreeUntouched", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree := build(t, &storage, 3, nil)
		_ = tree.Delete('m')
		require.Zero(t, tree.Count)
		requireContents(t, tree, alphabet, nil)

		keys := without(alphabet, 'm')
		tree = build(t, &storage, 3, keys)
		for _, k := range []rune{'A', 'm', '~'} {
			_ = tree.Delete(k)
			require.Equal(t, len(keys), tree.Count)
			requireContents(t, tree, alphabet, keys)
		}

		// Already deleted
		require.NoError(t, tree.Delete('c'))
		_ = tree.Delete('c')
		require.Equal(t, len(keys)-1, tree.Count)
		requireContents(t, tree, alphabet, without(keys, 'c'))
	})

	t.Run("DeleteIsWrittenToStore", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree := build(t, &storage, 3, alphabet)
		require.NoError(t, tree.Close())

		for _, k := range alphabet[5:15] {
			require.NoError(t, tree.Delete(k))
		}
		require.NoError(t, tree.Close())

		fresh, err := btree.FromStorage(tree.Root, &storage, cmp.Compare, 3)
		require.NoError(t, err)
		requireContents(t, fresh, alphabet, slices.Concat(alphabet[:5], alphabet[15:]))
	})

	t.Run("DeleteFails_BecauseStoreGetFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree := build(t, &storage, 3, alphabet)
		// Empty the cache in order to get store.Get() called
		require.NoError(t, tree.Close())

		getErr := errors.New("Store.Get() failed")
		storage.GetFn = func(int) (*btree.Node[rune, int, int], error) {
			return nil, getErr
		}
		require.ErrorIs(t, tree.Delete('m'), getErr)
		require.Equal(t, len(alphabet), tree.Count)

		storage.GetFn = nil
		requireContents(t, tree, alphabet, alphabet)
	})

	t.Run("DeleteFails_BecauseStoreUpdateFails", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree := build(t, &storage, 3, alphabet)
		require.NoError(t, tree.Close())

		updateErr := errors.New("Store.Update() failed")
		storage.UpdateFn = func(int, *btree.Node[rune, int, int]) error {
			return updateErr
		}

		// The cache is write-back: the error may only show up on flush.
		require.ErrorIs(t, errors.Join(tree.Delete('m'), tree.Close()), updateErr)
	})
}

// copyingStore returns a new copy of the node on every Get, as the SQLite store
// does. The in-memory one returns its own nodes, which hides a missing Update or
// a read that bypasses the cache.
type copyingStore struct {
	btree.InMemoryStore[rune, int]
}

func (s *copyingStore) Get(ptr int) (*btree.Node[rune, int, int], error) {
	n, err := s.InMemoryStore.Get(ptr)
	if err != nil {
		return nil, err
	}
	return &btree.Node[rune, int, int]{
		Version:  n.Version,
		Keys:     slices.Clone(n.Keys),
		Pointers: slices.Clone(n.Pointers),
		Values:   slices.Clone(n.Values),
	}, nil
}

func TestDeleteRebalances(t *testing.T) {
	// Verify prints on every call.
	stdout := os.Stdout
	devnull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	require.NoError(t, err)
	os.Stdout = devnull
	t.Cleanup(func() {
		os.Stdout = stdout
		devnull.Close()
	})

	// requireTree checks the invariants of the tree, and that it holds
	// exactly the keys of want, which is sorted.
	requireTree := func(t *testing.T, tree *btree.BTree[rune, int, int], want []rune) {
		t.Helper()
		require.NoError(t, tree.Verify())
		require.Equal(t, len(want), tree.Count)

		it, err := tree.ScanAll()
		require.NoError(t, err)
		got := make([]rune, 0, len(want))
		for it.Next() {
			k, v := it.Current()
			if int(k) != v {
				t.Fatalf("key %d has value %d", k, v)
			}
			got = append(got, k)
		}
		require.NoError(t, it.Err())
		if !slices.Equal(want, got) {
			t.Fatalf("want keys %v, got %v", want, got)
		}
	}

	remove := func(keys []rune, k rune) []rune {
		i, found := slices.BinarySearch(keys, k)
		if !found {
			return keys
		}
		return slices.Delete(keys, i, i+1)
	}

	for _, tc := range []struct{ order, count int }{
		{3, 300}, {4, 300}, {5, 300}, {8, 300}, {50, 3000}, {51, 3000},
	} {
		for _, name := range []string{"Ascending", "Descending", "Shuffled"} {
			t.Run(fmt.Sprintf("DeleteAll/%s/Order%d", name, tc.order), func(t *testing.T) {
				rng := rand.New(rand.NewPCG(1, 2))
				tree, err := btree.New(&copyingStore{}, cmp.Compare[rune], tc.order)
				require.NoError(t, err)

				var keys []rune
				for _, k := range rng.Perm(tc.count) {
					require.NoError(t, tree.Insert(rune(k), k))
					keys = append(keys, rune(k))
				}
				want := slices.Sorted(slices.Values(keys))

				switch name {
				case "Ascending":
					slices.Sort(keys)
				case "Descending":
					slices.Sort(keys)
					slices.Reverse(keys)
				case "Shuffled":
					rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
				}

				for i, k := range keys {
					require.NoError(t, tree.Delete(k))
					want = remove(want, k)
					// Checking a large tree on every step is slow.
					if tc.count <= 300 || i%25 == 0 || len(want) < 100 {
						requireTree(t, tree, want)
					}
				}

				// The tree shrank back to an empty leaf.
				nodes := 0
				for it := tree.IterDFS(); it.Next(); {
					nodes++
				}
				require.Equal(t, 1, nodes)
			})
		}

		// Inserting in leaves that lent or merged catches the ones that
		// share memory.
		t.Run(fmt.Sprintf("InsertsAndDeletes/Order%d", tc.order), func(t *testing.T) {
			for seed := range uint64(3) {
				rng := rand.New(rand.NewPCG(seed, 2))
				tree, err := btree.New(&copyingStore{}, cmp.Compare[rune], tc.order)
				require.NoError(t, err)

				var want []rune
				for step := range 1500 {
					k := rune(rng.IntN(300))
					i, found := slices.BinarySearch(want, k)
					if step >= 300 && rng.IntN(2) == 0 {
						require.NoError(t, tree.Delete(k))
						want = remove(want, k)
					} else if found {
						require.ErrorIs(t, tree.Insert(k, int(k)), btree.ErrExists)
					} else {
						require.NoError(t, tree.Insert(k, int(k)))
						want = slices.Insert(want, i, k)
					}
					if step%10 == 0 {
						requireTree(t, tree, want)
					}
				}
				requireTree(t, tree, want)
			}
		})
	}
}

func TestCount(t *testing.T) {
	t.Run("EmptyTree", func(t *testing.T) {
		storage := &btree.InMemoryStore[rune, int]{}
		tree, err := btree.New(storage, cmp.Compare, 3)
		require.NoError(t, err)
		require.Equal(t, 0, tree.Count)
	})

	t.Run("Insert_onlyNewKeys", func(t *testing.T) {
		storage := &btree.InMemoryStore[rune, int]{}
		tree, err := btree.New[rune, int, int](storage, cmp.Compare, 3)
		require.NoError(t, err)

		alphabet := []rune("abcdefghijklmnopqrstuvwxyz")
		for i, r := range alphabet {
			require.NoError(t, tree.Insert(r, i))
			require.Equal(t, i+1, tree.Count)
		}
	})

	t.Run("InsertDuplicates", func(t *testing.T) {
		storage := &btree.InMemoryStore[rune, int]{}
		tree, err := btree.New[rune, int, int](storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))
		require.Equal(t, 1, tree.Count)

		require.ErrorIs(t, tree.Insert('a', 2), btree.ErrExists)
		require.Equal(t, 1, tree.Count)
	})

	t.Run("UpdateExistingKey", func(t *testing.T) {
		storage := &btree.InMemoryStore[rune, int]{}
		tree, err := btree.New[rune, int, int](storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Insert('a', 1))
		require.Equal(t, 1, tree.Count)

		require.NoError(t, tree.Update('a', 99))
		require.Equal(t, 1, tree.Count)
	})

	t.Run("UpdateOnMissingKey", func(t *testing.T) {
		storage := &btree.InMemoryStore[rune, int]{}
		tree, err := btree.New[rune, int, int](storage, cmp.Compare, 3)
		require.NoError(t, err)

		require.NoError(t, tree.Update('x', 7))
		require.Equal(t, 1, tree.Count)
	})

	t.Run("ManySameKeyInserts", func(t *testing.T) {
		storage := &btree.InMemoryStore[rune, int]{}
		tree, err := btree.New[rune, int, int](storage, cmp.Compare, 4)
		require.NoError(t, err)

		const n = 1000
		for i := range 1000 {
			require.NoError(t, tree.Insert(rune(i), i))
		}
		require.Equal(t, n, tree.Count)

		for i := range n / 2 {
			require.ErrorIs(t, tree.Insert(rune(i), i), btree.ErrExists)
		}
		require.Equal(t, n, tree.Count)
	})
}

func TestStats(t *testing.T) {
	t.Run("Stats_missThenHit", func(t *testing.T) {
		storage := btree.InMemoryStore_t[rune, int]{}
		tree, err := btree.New(&storage, cmp.Compare, 3)
		require.NoError(t, err)

		h0, m0, s0 := tree.Stats()
		require.Zero(t, h0, "an new empty tree can not generate any access on cache")
		require.Zero(t, m0, "an new empty tree should have an empty cache")
		require.Zero(t, s0, "an new empty tree should have an empty cache")

		// Trigger one cache miss + one item in cache
		require.NoError(t, tree.Insert('a', 1))
		h1, m1, s1 := tree.Stats()
		require.Equal(t, h1, h0, "no hit should happend on a first insertion in cache")
		require.Equal(t, m1, m0+1, "expected at least one cache miss on first insertion")
		require.Equal(t, s1, s0+1, "cache size should increase once on first insertion")

		// Trigger one access
		_, _, err = tree.Find('a')
		require.NoError(t, err)
		h2, m2, s2 := tree.Stats()
		require.Equal(t, h2, h1+1, "expected a hit on a cache access")
		require.Equal(t, m2, m1, "expected no cache miss on an access")
		require.Equal(t, s2, s1, "cache size should not vary on an access")

		// Trigger one access again
		_, _, err = tree.Find('a')
		require.NoError(t, err)
		h3, m3, s3 := tree.Stats()
		require.Equal(t, h3, h2+1, "expected a hit on a cache access")
		require.Equal(t, m3, m1, "expected no cache miss on an access")
		require.Equal(t, s3, s1, "cache size should not vary on an access")

		// Trigger one access yet again
		require.NoError(t, tree.Update('a', 42))
		h4, m4, s4 := tree.Stats()
		require.Equal(t, h4, h3+1, "expected a hit on an cache update")
		require.Equal(t, m4, m1, "expected no cache miss on an update")
		require.Equal(t, s4, s1, "cache size should not increase on an update")

		// Trigger cache flush
		require.NoError(t, tree.Close())
		h5, m5, s5 := tree.Stats()
		require.Equal(t, h5, h4, "flushing the cache should not generate any access")
		require.NotZero(t, m5, "flushing the cache should not reset the cache miss value")
		require.Zero(t, s5, "flushing the cache should generate an empty cache")

		// Trigger no access, a cache miss, one item in cache
		require.NoError(t, tree.Update('a', 2))
		h6, m6, s6 := tree.Stats()
		require.Equal(t, h6, h5, "expected no hit on an update after a flush")
		require.Equal(t, m6, m5+1, "expected a cache miss on an update after a flush")
		require.Equal(t, s6, s5+1, "cache size should increase on an update after a flush")
	})
}
