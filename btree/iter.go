package btree

import "github.com/PlakarKorp/kloset/iterator"

type forwardIter[K any, P comparable, V any] struct {
	b       *BTree[K, P, V]
	ptr     P
	current *Node[K, P, V]
	err     error
	idx     int
}

func (fit *forwardIter[K, P, V]) Next() bool {
	if fit.err != nil {
		return false
	}

	fit.idx++
	if fit.idx < len(fit.current.Values) {
		return true
	}

	if fit.current.Next == nil {
		return false
	}
	nextptr := *fit.current.Next

	next, err := fit.b.cache.Get(nextptr)
	if err != nil {
		fit.err = err
		return false
	}

	fit.ptr = nextptr
	fit.current = next
	fit.idx = 0
	return true
}

func (fit *forwardIter[K, P, V]) Current() (K, V) {
	return fit.current.Keys[fit.idx], fit.current.Values[fit.idx]
}

func (fit *forwardIter[K, P, V]) Err() error {
	return fit.err
}

// ScanAll returns an iterator that visits all the values from the
// smaller one onwards.
func (b *BTree[K, P, V]) ScanAll() (iterator.Iterator[K, V], error) {
	ptr := b.Root

	var n *Node[K, P, V]
	for {
		node, err := b.cache.Get(ptr)
		if err != nil {
			return nil, err
		}

		if node.isleaf() {
			n = node
			break
		}
		ptr = node.Pointers[0]
	}

	return &forwardIter[K, P, V]{
		b:       b,
		ptr:     ptr,
		current: n,
		idx:     -1,
	}, nil
}

// ScanFrom returns an iterator that visits all the values starting
// from the given key, or the first key larger than the given one,
// onwards.
func (b *BTree[K, P, V]) ScanFrom(key K) (iterator.Iterator[K, V], error) {
	node, path, err := b.findleaf(key)
	if err != nil {
		return nil, err
	}

	ptr := path[len(path)-1]

	var (
		idx   int
		found bool
	)
	for idx = range node.Keys {
		if b.compare(key, node.Keys[idx]) <= 0 {
			found = true
			break
		}
	}
	if !found {
		if node.Next == nil {
			idx++ // key not found, make an empty iterator
		} else {
			ptr = *node.Next
			node, err = b.cache.Get(ptr)
			if err != nil {
				return nil, err
			}
			idx = 0
		}
	}

	idx-- // forwardIter.Next() will bump this
	return &forwardIter[K, P, V]{
		b:       b,
		ptr:     ptr,
		current: node,
		idx:     idx,
	}, nil
}

type step[K, P, V any] struct {
	ptr P
	idx int
}

type backwardIter[K any, P comparable, V any] struct {
	b     *BTree[K, P, V]
	cur   *Node[K, P, V]
	steps []step[K, P, V]
	err   error
}

func (bit *backwardIter[K, P, V]) dive(ptr P) error {
	for {
		node, err := bit.b.cache.Get(ptr)
		if err != nil {
			return err
		}

		bit.steps = append(bit.steps, step[K, P, V]{
			ptr: ptr,
			idx: len(node.Keys),
		})

		if node.isleaf() {
			bit.cur = node
			return nil
		}
		ptr = node.Pointers[len(node.Keys)]
	}
}

func (bit *backwardIter[K, P, V]) Next() bool {
	if bit.err != nil {
		return false
	}

	if len(bit.steps) == 0 {
		return false
	}

	if bit.steps[len(bit.steps)-1].idx > 0 {
		bit.steps[len(bit.steps)-1].idx--
		return true
	}

	// rewinding upwards to then dive down
	for len(bit.steps) > 1 {
		// discard last step
		bit.steps = bit.steps[:len(bit.steps)-1]
		last := bit.steps[len(bit.steps)-1]
		if last.idx == 0 {
			// bubble up once more
			continue
		}

		// fetch parent node
		node, err := bit.b.cache.Get(last.ptr)
		if err != nil {
			bit.err = err
			return false
		}

		bit.steps[len(bit.steps)-1].idx--
		bit.err = bit.dive(node.Pointers[bit.steps[len(bit.steps)-1].idx])
		bit.steps[len(bit.steps)-1].idx--
		return bit.err == nil
	}

	return false
}

func (bit *backwardIter[K, P, V]) Current() (K, V) {
	last := bit.steps[len(bit.steps)-1]
	return bit.cur.Keys[last.idx], bit.cur.Values[last.idx]
}

func (bit *backwardIter[K, P, V]) Err() error {
	return bit.err
}

func (b *BTree[K, P, V]) ScanAllReverse() (iterator.Iterator[K, V], error) {
	bit := &backwardIter[K, P, V]{
		b: b,
	}

	if err := bit.dive(b.Root); err != nil {
		return nil, err
	}

	return bit, nil
}

type dfsIter[K any, P comparable, V any] struct {
	b       *BTree[K, P, V]
	stack   []step[K, P, V]
	ptr     P
	current *Node[K, P, V]
	err     error
}

func (dit *dfsIter[K, P, V]) Next() bool {
	for dit.err == nil && len(dit.stack) > 0 {
		s := &dit.stack[len(dit.stack)-1]

		dit.ptr = s.ptr
		dit.current, dit.err = dit.b.cache.Get(dit.ptr)
		if dit.err != nil {
			return false
		}
		if s.idx == -1 {
			s.idx++
			return true
		}
		if s.idx == len(dit.current.Pointers) {
			dit.stack = dit.stack[:len(dit.stack)-1]
			continue
		}

		s.idx++
		dit.stack = append(dit.stack, step[K, P, V]{dit.current.Pointers[s.idx-1], -1})
	}
	return false
}

func (dit *dfsIter[K, P, V]) Current() (P, *Node[K, P, V]) {
	return dit.ptr, dit.current
}

func (dit *dfsIter[K, P, V]) Err() error {
	return dit.err
}

func (b *BTree[K, P, V]) IterDFS() iterator.Iterator[P, *Node[K, P, V]] {
	return &dfsIter[K, P, V]{
		b:     b,
		stack: []step[K, P, V]{{b.Root, -1}},
	}
}

type forwardDFSIter[K any, P comparable, V any] struct {
	b     *BTree[K, P, V]
	curr  *Node[K, P, V]
	stack []step[K, P, V]
	err   error
}

func (fdit *forwardDFSIter[K, P, V]) Current() (K, V) {
	step := fdit.stack[len(fdit.stack)-1]
	return fdit.curr.Keys[step.idx], fdit.curr.Values[step.idx]
}

func (fdit *forwardDFSIter[K, P, V]) Err() error {
	return fdit.err
}

func (fdit *forwardDFSIter[K, P, V]) Next() bool {
	for fdit.err == nil && len(fdit.stack) > 0 {
		current := fdit.stack[len(fdit.stack)-1]
		var node *Node[K, P, V]
		node, fdit.err = fdit.b.cache.Get(current.ptr)
		if fdit.err != nil {
			return false
		}

		if node.isleaf() {
			fdit.curr = node
			// leaf not exhausted yet
			if current.idx < len(fdit.curr.Keys)-1 {
				current.idx++
				fdit.stack[len(fdit.stack)-1] = current
				return true
			} else {
				// pop the leaf to then get the next one
				fdit.stack = fdit.stack[:len(fdit.stack)-1]
				fdit.curr = nil
				continue
			}
		}

		// exhausted intermediate node
		if current.idx+1 >= len(node.Pointers) {
			// pop the node
			fdit.stack = fdit.stack[:len(fdit.stack)-1]
			continue
		}
		// move to the next pointer
		current.idx++
		fdit.stack[len(fdit.stack)-1] = current
		// stack next node to explore
		new := step[K, P, V]{
			ptr: node.Pointers[current.idx],
			idx: -1,
		}
		fdit.stack = append(fdit.stack, new)
	}
	return false
}
