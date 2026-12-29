package caching

import (
	"encoding/binary"
	"math/bits"
	"sync/atomic"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
)

// Bloom filter over (type, MAC) pairs, safe for concurrent use without locks.
type BlobFilter struct {
	words []atomic.Uint64
	mask  uint64 // number of bits - 1
	n     atomic.Uint64
}

// A filter with m bits, n entries and k hashes gives false positives at a
// rate of about (1 - e^(-k*n/m))^k, lowest when k = (m/n)*ln(2). At 10 bits
// per entry and 7 hashes that is about 0.8%.
// The two constants are tied: change one, change the other.
const (
	blobFilterBitsPerEntry = 10
	blobFilterHashes       = 7
)

// Return an empty filter of `size' bytes, rounded up to a power of two and
// to at least one 64-bit word.
func NewBlobFilter(size uint64) *BlobFilter {
	words := uint64(1)
	if size > 8 {
		words = 1 << bits.Len64((size-1)/8)
	}
	return &BlobFilter{
		words: make([]atomic.Uint64, words),
		mask:  words*64 - 1,
	}
}

// SplitMix64 finalizer, with the shifts and multipliers of Stafford's Mix13.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Turn a (type, MAC) pair into the two hashes Add() and MayContain() derive
// their `blobFilterHashes' bit positions from, h1 + i*h2 (Kirsch and
// Mitzenmacher double hashing).
//
// The MAC is already uniform: mix64 spreads the type across every bit and
// evens out MACs that are not, which would otherwise only raise the false
// positive rate. h2 is odd so that, the filter size being a power of two, the
// positions of a pair are all distinct.
func blobFilterHashPair(t resources.Type, mac objects.MAC) (uint64, uint64) {
	a := binary.LittleEndian.Uint64(mac[0:8]) ^ binary.LittleEndian.Uint64(mac[16:24])
	b := binary.LittleEndian.Uint64(mac[8:16]) ^ binary.LittleEndian.Uint64(mac[24:32])
	return mix64(a ^ uint64(t)*0x9e3779b97f4a7c15), mix64(b+uint64(t)) | 1
}

// Add the pair to the filter.
func (bf *BlobFilter) Add(t resources.Type, mac objects.MAC) {
	h1, h2 := blobFilterHashPair(t, mac)
	for i := range uint64(blobFilterHashes) {
		bit := (h1 + i*h2) & bf.mask
		bf.words[bit>>6].Or(1 << (bit & 63))
	}
	bf.n.Add(1)
}

// MayContain never returns false for a pair that was added: false means the
// pair was definitely never added, true means it may have been and has to be
// confirmed with a real lookup.
//
// Callers MUST only use a false answer to skip a lookup that would have found
// nothing, so a filter can make a duplicate check cheaper but never make it
// answer "present" for a missing blob.
func (bf *BlobFilter) MayContain(t resources.Type, mac objects.MAC) bool {
	h1, h2 := blobFilterHashPair(t, mac)
	for i := range uint64(blobFilterHashes) {
		bit := (h1 + i*h2) & bf.mask
		if bf.words[bit>>6].Load()&(1<<(bit&63)) == 0 {
			return false
		}
	}
	return true
}

// Return the number of Add calls, duplicates included.
func (bf *BlobFilter) Count() uint64 {
	return bf.n.Load()
}

// Return the size of the filter in bits.
func (bf *BlobFilter) Bits() uint64 {
	return bf.mask + 1
}
