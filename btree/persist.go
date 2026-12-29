package btree

func persist[K any, PA, PB comparable, VA, VB any](b *BTree[K, PA, VA], store Storer[K, PB, VB], conv func(VA) (VB, error), node *Node[K, PA, VA]) (PB, error) {
	var ptrs []PB
	var zero PB
	var vals []VB

	for i := range node.Pointers {
		child, err := b.cache.Get(node.Pointers[i])
		if err != nil {
			return zero, err
		}

		ptr, err := persist(b, store, conv, child)
		if err != nil {
			return zero, err
		}
		ptrs = append(ptrs, ptr)
	}

	for i := range node.Values {
		val, err := conv(node.Values[i])
		if err != nil {
			return zero, err
		}
		vals = append(vals, val)
	}

	newnode := &Node[K, PB, VB]{
		Keys:     node.Keys,
		Values:   vals,
		Pointers: ptrs,
	}
	return store.Put(newnode)
}

// Persist converts a BTree from one storage backend to another.  The
// given store only needs to provide a working Put method, since by
// design Persist inserts the nodes in post-order in a way that's suitable
// for a content-addressed store, and never updates existing nodes nor
// retrieves inserted ones.
func Persist[K any, PA, PB comparable, VA, VB any](b *BTree[K, PA, VA], store Storer[K, PB, VB], conv func(VA) (VB, error)) (ptr PB, err error) {
	root, err := b.cache.Get(b.Root)
	if err != nil {
		return
	}

	return persist(b, store, conv, root)
}
