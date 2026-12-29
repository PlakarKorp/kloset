package btree

import (
	"errors"
	"io"
	"slices"
	"sync"

	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/vmihailenco/msgpack/v5"
)

var (
	ErrOrder  = errors.New("btree: order must be >= 3")
	ErrStore  = errors.New("btree: storage can not be nil")
	ErrExists = errors.New("Item already exists")
)

const (
	BTREE_VERSION = "1.0.0"
	NODE_VERSION  = "1.0.0"
)

func init() {
	versioning.Register(resources.RT_BTREE_ROOT, versioning.FromString(BTREE_VERSION))
	versioning.Register(resources.RT_BTREE_NODE, versioning.FromString(NODE_VERSION))
}

type Storer[K any, P comparable, V any] interface {
	// Get returns the node pointed by P.  The pointer is one
	// previously returned by the Put method.
	Get(P) (*Node[K, P, V], error)
	// Updates in-place the node pointed by P.
	Update(P, *Node[K, P, V]) error
	// Put saves a new node and returns its address, or an error.
	Put(*Node[K, P, V]) (P, error)

	Close() error
}

type Node[K any, P comparable, V any] struct {
	Version versioning.Version `msgpack:"version"`

	// An intermediate node has only Keys and Pointers, while
	// leaves have only keys and values and optionally a next
	// pointer.
	//
	// invariant: len(Pointers) == len(Keys) + 1 in intermediate nodes
	// invariant: len(Values)   == len(Keys)     in leaf nodes
	Keys     []K `msgpack:"keys"`
	Pointers []P `msgpack:"pointers"`
	Values   []V `msgpack:"values"`
}

// BTree implements a B+tree.  K is the type for the key, V for the
// value stored, and P is a pointer type: it could be a disk sector,
// a MAC in a packfile, or a key in a db.  or more.
type BTree[K any, P comparable, V any] struct {
	Version versioning.Version
	Order   int
	Count   int
	Root    P
	cache   *cache[K, P, V]
	compare func(K, K) int
	rwlock  sync.RWMutex
}

// New returns a new, empty tree.
func New[K any, P comparable, V any](store Storer[K, P, V], compare func(K, K) int, order int) (*BTree[K, P, V], error) {
	if order < 3 {
		return nil, ErrOrder
	}
	if store == nil {
		return nil, ErrStore
	}
	root := Node[K, P, V]{
		Version: versioning.FromString(NODE_VERSION),
	}
	ptr, err := store.Put(&root)
	if err != nil {
		return nil, err
	}

	return &BTree[K, P, V]{
		Order:   order,
		Root:    ptr,
		cache:   cachefor(store, order),
		compare: compare,
	}, nil
}

// FromStorage returns a btree from the given storage.  The root must
// exist, eventually empty, i.e. it should be a tree previously
// created via New().
func FromStorage[K any, P comparable, V any](root P, store Storer[K, P, V], compare func(K, K) int, order int) (*BTree[K, P, V], error) {
	if order < 3 {
		return nil, ErrOrder
	}
	if store == nil {
		return nil, ErrStore
	}
	return &BTree[K, P, V]{
		Version: versioning.FromString(BTREE_VERSION),
		Order:   order,
		Root:    root,
		cache:   cachefor(store, order),
		compare: compare,
	}, nil
}

func Deserialize[K any, P comparable, V any](rd io.Reader, store Storer[K, P, V], compare func(K, K) int) (*BTree[K, P, V], error) {
	var root BTree[K, P, V]
	if err := msgpack.NewDecoder(rd).Decode(&root); err != nil {
		return nil, err
	}
	return FromStorage(root.Root, store, compare, root.Order)
}

func (b *BTree[K, P, V]) Close() error {
	return b.cache.Close()
}

func newNodeFrom[K any, P comparable, V any](keys []K, pointers []P, values []V) *Node[K, P, V] {
	node := &Node[K, P, V]{
		Version:  versioning.FromString(NODE_VERSION),
		Keys:     make([]K, len(keys)),
		Pointers: make([]P, len(pointers)),
		Values:   make([]V, len(values)),
	}
	copy(node.Keys, keys)
	copy(node.Pointers, pointers)
	copy(node.Values, values)
	return node
}

func (n *Node[K, P, V]) isleaf() bool {
	return len(n.Pointers) == 0
}

func (b *BTree[K, P, V]) findleaf(key K) (node *Node[K, P, V], path []P, err error) {
	ptr := b.Root

	for {
		path = append(path, ptr)
		node, err = b.cache.Get(ptr)
		if err != nil {
			return
		}

		if node.isleaf() {
			return
		}

		idx, found := slices.BinarySearchFunc(node.Keys, key, b.compare)
		if found {
			idx++
		}
		if idx < len(node.Keys) {
			ptr = node.Pointers[idx]
		} else {
			ptr = node.Pointers[len(node.Keys)]
		}
	}
}

func (b *BTree[K, P, V]) Find(key K) (val V, found bool, err error) {
	b.rwlock.RLock()
	defer b.rwlock.RUnlock()

	leaf, _, err := b.findleaf(key)
	if err != nil {
		return
	}

	val, found = leaf.find(key, b.compare)
	return val, found, nil
}

func (n *Node[K, P, V]) find(key K, cmp func(K, K) int) (val V, found bool) {
	idx, found := slices.BinarySearchFunc(n.Keys, key, cmp)
	if found {
		return n.Values[idx], true
	}
	return val, false
}

func (n *Node[K, P, V]) insertAt(idx int, key K, val V) {
	n.Keys = slices.Insert(n.Keys, idx, key)
	n.Values = slices.Insert(n.Values, idx, val)
}

func (n *Node[K, P, V]) insertInternal(idx int, key K, ptr P) {
	// Pointers and Keys have different cardinalities, but to
	// decide whether to append or insert in Pointers we need
	// to consider the length of the keys.
	if idx >= len(n.Keys) {
		n.Keys = append(n.Keys, key)
		n.Pointers = append(n.Pointers, ptr)
		return
	}

	n.Keys = slices.Insert(n.Keys, idx, key)
	n.Pointers = slices.Insert(n.Pointers, idx+1, ptr)
}

func (b *BTree[K, P, V]) findsplit(key K, node *Node[K, P, V]) (int, bool) {
	return slices.BinarySearchFunc(node.Keys, key, b.compare)
}

func (n *Node[K, P, V]) split() (new *Node[K, P, V]) {
	cutoff := (len(n.Keys)+1)/2 - 1
	if cutoff == 0 {
		cutoff = 1
	}

	if n.isleaf() {
		new = newNodeFrom(n.Keys[cutoff:], []P{}, n.Values[cutoff:])
		n.Values = n.Values[:cutoff]
	} else {
		new = newNodeFrom(n.Keys[cutoff:], n.Pointers[cutoff+1:], []V{})
		n.Pointers = n.Pointers[:cutoff+1]
	}
	n.Keys = n.Keys[:cutoff]
	return new
}

func (b *BTree[K, P, V]) insert(key K, val V, overwrite bool) error {
	node, path, err := b.findleaf(key)
	if err != nil {
		return err
	}

	ptr := path[len(path)-1]
	path = path[:len(path)-1]

	idx, found := b.findsplit(key, node)
	if found {
		if overwrite {
			node.Values[idx] = val
			return b.cache.Update(ptr, node)
		}
		return ErrExists
	}

	b.Count++

	node.insertAt(idx, key, val)
	if len(node.Keys) < b.Order {
		return b.cache.Update(ptr, node)
	}

	new := node.split()
	newptr, err := b.cache.Put(new)
	if err != nil {
		return err
	}
	if err := b.cache.Update(ptr, node); err != nil {
		return err
	}

	key = new.Keys[0]
	return b.insertUpwards(key, newptr, path)
}

func (b *BTree[K, P, V]) Insert(key K, val V) error {
	b.rwlock.Lock()
	defer b.rwlock.Unlock()

	return b.insert(key, val, false)
}

func (b *BTree[K, P, V]) Update(key K, val V) error {
	b.rwlock.Lock()
	defer b.rwlock.Unlock()

	return b.insert(key, val, true)
}

func (b *BTree[K, P, V]) insertUpwards(key K, ptr P, path []P) error {
	for i := len(path) - 1; i >= 0; i-- {
		node, err := b.cache.Get(path[i])
		if err != nil {
			return err
		}

		idx, found := b.findsplit(key, node)
		if found {
			panic("broken invariant: duplicate key in intermediate node")
		}

		node.insertInternal(idx, key, ptr)
		if len(node.Keys) < b.Order {
			return b.cache.Update(path[i], node)
		}

		new := node.split()
		key = new.Keys[0]
		new.Keys = new.Keys[1:]
		ptr, err = b.cache.Put(new)
		if err != nil {
			return err
		}
		if err := b.cache.Update(path[i], node); err != nil {
			return err
		}
	}

	// reached the root, growing the tree
	newroot := &Node[K, P, V]{
		Version:  versioning.FromString(NODE_VERSION),
		Keys:     []K{key},
		Pointers: []P{b.Root, ptr},
	}
	rootptr, err := b.cache.Put(newroot)
	if err != nil {
		return err
	}
	b.Root = rootptr
	return nil
}

func (b *BTree[K, P, V]) delete(key K) error {
	node, path, err := b.findleaf(key)
	if err != nil {
		return err
	}
	index, found := b.findsplit(key, node)
	if !found {
		return nil
	}
	node.Keys = slices.Delete(node.Keys, index, index+1)
	node.Values = slices.Delete(node.Values, index, index+1)

	leafPtr := path[len(path)-1]
	if err := b.cache.Update(leafPtr, node); err != nil {
		return err
	}

	b.Count--
	if err := b.balance(path); err != nil {
		return err
	}

	return nil
}

func (b *BTree[K, P, V]) balance(path []P) error {
	minKeys := b.minKeys()
	for i := len(path) - 1; i > 0; i-- {

		nodePtr := path[i]
		node, err := b.cache.Get(nodePtr)
		if err != nil {
			return err
		}
		if len(node.Keys) >= minKeys {
			continue
		}
		parentPtr := path[i-1]
		parent, err := b.cache.Get(parentPtr)
		if err != nil {
			return err
		}
		borrowed, err := b.tryBorrowLeft(node, parent, nodePtr, parentPtr)
		if err != nil {
			return err
		}
		if borrowed {
			continue
		}
		borrowed, err = b.tryBorrowRight(node, parent, nodePtr, parentPtr)
		if err != nil {
			return err
		}
		if borrowed {
			continue
		}
		_, err = b.tryMerge(node, parent, nodePtr, parentPtr)
		if err != nil {
			return err
		}
	}
	// root might have no key and a single child, shorten the tree
	root, err := b.cache.Get(b.Root)
	if err != nil {
		return err
	}
	if !root.isleaf() && len(root.Keys) == 0 {
		b.Root = root.Pointers[0]
	}
	return nil
}

func (b *BTree[K, P, V]) minKeys() int {
	return (b.Order - 1) / 2
}

func (b *BTree[K, P, V]) tryBorrowLeft(borrower, parent *Node[K, P, V], borrowerPtr, parentPtr P) (bool, error) {
	indexInParent := slices.Index(parent.Pointers, borrowerPtr)
	// Key index that sits between sibling nodes
	separatorIndex := indexInParent - 1
	if indexInParent == 0 {
		return false, nil
	}
	leftSibling := parent.Pointers[indexInParent-1]
	leftNode, err := b.cache.Get(leftSibling)
	if err != nil {
		return false, err
	}
	if len(leftNode.Keys) <= b.minKeys() {
		return false, nil
	}
	lastKeyIndex := len(leftNode.Keys) - 1
	if borrower.isleaf() {
		borrower.Keys = slices.Insert(borrower.Keys, 0, leftNode.Keys[lastKeyIndex])
		borrower.Values = slices.Insert(borrower.Values, 0, leftNode.Values[lastKeyIndex])
		leftNode.Keys = leftNode.Keys[:lastKeyIndex]
		leftNode.Values = leftNode.Values[:lastKeyIndex]
		parent.Keys[separatorIndex] = borrower.Keys[0]
	} else {
		borrower.Keys = slices.Insert(borrower.Keys, 0, parent.Keys[separatorIndex])
		borrower.Pointers = slices.Insert(borrower.Pointers, 0, leftNode.Pointers[len(leftNode.Pointers)-1])
		parent.Keys[separatorIndex] = leftNode.Keys[lastKeyIndex]
		leftNode.Pointers = leftNode.Pointers[:len(leftNode.Pointers)-1]
		leftNode.Keys = leftNode.Keys[:lastKeyIndex]
	}
	// Update store
	if err := b.updateNodes([]updatePair[K, P, V]{
		{leftSibling, leftNode},
		{borrowerPtr, borrower},
		{parentPtr, parent},
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (b *BTree[K, P, V]) tryBorrowRight(borrower, parent *Node[K, P, V], borrowerPtr, parentPtr P) (bool, error) {
	indexInParent := slices.Index(parent.Pointers, borrowerPtr)
	// Key index that sits between sibling nodes
	separatorIndex := indexInParent
	// no right sibling
	if indexInParent+1 >= len(parent.Pointers) {
		return false, nil
	}
	rightSibling := parent.Pointers[indexInParent+1]
	rightNode, err := b.cache.Get(rightSibling)
	if err != nil {
		return false, err
	}
	if len(rightNode.Keys) <= b.minKeys() {
		return false, nil
	}
	if borrower.isleaf() {
		// Take first key / value from right sibling and append it
		borrower.Keys = append(borrower.Keys, rightNode.Keys[0])
		borrower.Values = append(borrower.Values, rightNode.Values[0])
		rightNode.Keys = rightNode.Keys[1:]
		rightNode.Values = rightNode.Values[1:]
		// Update parent key
		parent.Keys[separatorIndex] = rightNode.Keys[0]
	} else {
		borrower.Keys = append(borrower.Keys, parent.Keys[separatorIndex])
		borrower.Pointers = append(borrower.Pointers, rightNode.Pointers[0])
		parent.Keys[separatorIndex] = rightNode.Keys[0]
		rightNode.Keys = slices.Delete(rightNode.Keys, 0, 1)
		rightNode.Pointers = slices.Delete(rightNode.Pointers, 0, 1)
	}
	// Update store
	if err := b.updateNodes([]updatePair[K, P, V]{
		{rightSibling, rightNode},
		{borrowerPtr, borrower},
		{parentPtr, parent},
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (b *BTree[K, P, V]) tryMerge(merging, parent *Node[K, P, V], mergingPtr, parentPtr P) (bool, error) {
	// try to merge right sibling into `merging`
	indexInParent := slices.Index(parent.Pointers, mergingPtr)
	separatorIndex := indexInParent
	if indexInParent+1 >= len(parent.Pointers) {
		// no right sibling, get left sibling and merge `merging` into left sibling
		if indexInParent-1 >= 0 {
			leftSibling := parent.Pointers[indexInParent-1]
			leftNode, err := b.cache.Get(leftSibling)
			if err != nil {
				return false, err
			}
			return b.tryMerge(leftNode, parent, leftSibling, parentPtr)
		} else {
			// no sibling at all, we cannot merge
			return false, nil
		}
	}
	rightSibling := parent.Pointers[indexInParent+1]
	rightNode, err := b.cache.Get(rightSibling)
	if err != nil {
		return false, err
	}
	if merging.isleaf() {
		// merging two leaves, remove separator
		merging.Keys = append(merging.Keys, rightNode.Keys...)
		merging.Values = append(merging.Values, rightNode.Values...)
	} else {
		// merging two nodes, separator comes down
		merging.Keys = append(merging.Keys, parent.Keys[separatorIndex])
		merging.Keys = append(merging.Keys, rightNode.Keys...)
		merging.Pointers = append(merging.Pointers, rightNode.Pointers...)
	}
	parent.Keys = slices.Delete(parent.Keys, separatorIndex, separatorIndex+1)
	parent.Pointers = slices.Delete(parent.Pointers, indexInParent+1, indexInParent+2)

	// Update store
	if err := b.updateNodes([]updatePair[K, P, V]{
		{mergingPtr, merging},
		{parentPtr, parent},
	}); err != nil {
		return false, err
	}

	return true, nil
}

type updatePair[K any, P comparable, V any] struct {
	ptr  P
	node *Node[K, P, V]
}

func (b *BTree[K, P, V]) updateNodes(pairs []updatePair[K, P, V]) error {
	for _, pair := range pairs {
		if err := b.cache.Update(pair.ptr, pair.node); err != nil {
			return err
		}
	}
	return nil
}

func (b *BTree[K, P, V]) Delete(key K) error {
	b.rwlock.Lock()
	defer b.rwlock.Unlock()

	return b.delete(key)
}

func (b *BTree[K, P, V]) Stats() (hits, miss, size uint64) {
	return b.cache.lru.Stats()
}
