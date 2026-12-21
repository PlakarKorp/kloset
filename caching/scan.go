package caching

import (
	"fmt"
	"iter"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
)

// Define the size of the bloom filter that every ScanCache creates for its
// deltas.
//
// 2 MiB (2^24 bits) stays under a 1% false positive rate up to about 1.7M
// deltas and degrades past that (about 9% at 3M deltas and 23% at 4M).
const scanDeltaFilterSize = 2 << 20

type ScanCache struct {
	kvcache
	deltaFilter *BlobFilter
}

type ScanBatch struct {
	Batch
	deltaFilter *BlobFilter
}

func newScanCache(cons Constructor, snapshotID [32]byte) (*ScanCache, error) {
	cache, err := cons(CACHE_VERSION, "scan", fmt.Sprintf("%x", snapshotID), DeleteOnClose)
	if err != nil {
		return nil, err
	}

	return &ScanCache{
		kvcache:     kvcache{cache},
		deltaFilter: NewBlobFilter(scanDeltaFilterSize),
	}, nil
}

func (c *ScanCache) NewScanBatch() *ScanBatch {
	return &ScanBatch{Batch: c.cache.NewBatch(), deltaFilter: c.deltaFilter}
}

// Return a filter of every delta written to this cache.
func (c *ScanCache) DeltaFilter() *BlobFilter {
	return c.deltaFilter
}

func (c *ScanBatch) PutDelta(blobType resources.Type, blobCsum, packfile objects.MAC, data []byte) error {
	c.deltaFilter.Add(blobType, blobCsum)
	return c.Put(fmt.Appendf(nil, "__delta__:%d:%x:%x", blobType, blobCsum, packfile), data)
}

func (c *ScanCache) PutState(stateID objects.MAC, data []byte) error {
	return c.put("__state__", fmt.Sprintf("%x", stateID), data)
}

func (c *ScanCache) HasState(stateID objects.MAC) (bool, error) {
	panic("HasState should never be used on the ScanCache backend")
}

func (c *ScanCache) GetLatestState() (objects.MAC, error) {
	return objects.NilMac, nil
}

func (c *ScanCache) GetStates() (map[objects.MAC][]byte, error) {
	panic("GetStates should never be used on the ScanCache backend")
}

func (c *ScanCache) DelState(stateID objects.MAC) error {
	panic("DelStates should never be used on the ScanCache backend")
}

func (c *ScanCache) GetDelta(blobType resources.Type, blobCsum objects.MAC) iter.Seq2[objects.MAC, []byte] {
	// Every delta goes through PutDelta (of the cache or of one of its
	// batches), which adds it to deltaFilter before writing it, so a filter
	// miss proves the cache holds no delta for that blob.
	if !c.deltaFilter.MayContain(blobType, blobCsum) {
		return func(func(objects.MAC, []byte) bool) {}
	}
	return c.getObjectsWithMAC(fmt.Sprintf("__delta__:%d:%x:", blobType, blobCsum))
}

func (c *ScanCache) PutDelta(blobType resources.Type, blobCsum, packfile objects.MAC, data []byte) error {
	c.deltaFilter.Add(blobType, blobCsum)
	return c.put("__delta__", fmt.Sprintf("%d:%x:%x", blobType, blobCsum, packfile), data)
}

func (c *ScanCache) GetDeltasByType(blobType resources.Type) iter.Seq2[objects.MAC, []byte] {
	return c.getObjectsWithMAC(fmt.Sprintf("__delta__:%d:", blobType))
}

func (c *ScanCache) GetDeltas() iter.Seq2[objects.MAC, []byte] {
	return c.getObjectsWithMAC("__delta__:")
}

func (c *ScanCache) DelDelta(blobType resources.Type, blobCsum, packfileMAC objects.MAC) error {
	return c.delete("__delta__", fmt.Sprintf("%d:%x:%x", blobType, blobCsum, packfileMAC))
}

func (c *ScanCache) PutColoured(blobType resources.Type, blobCsum objects.MAC, data []byte) error {
	return c.put("__deleted__", fmt.Sprintf("%d:%x", blobType, blobCsum), data)
}

func (c *ScanCache) HasColoured(blobType resources.Type, blobCsum objects.MAC) (bool, error) {
	return c.has("__deleted__", fmt.Sprintf("%d:%x", blobType, blobCsum))
}

func (c *ScanCache) GetColouredEntries() iter.Seq2[objects.MAC, []byte] {
	return c.getObjectsWithMAC("__deleted__:")
}

func (c *ScanCache) GetColouredEntriesByType(blobType resources.Type) iter.Seq2[objects.MAC, []byte] {
	return c.getObjectsWithMAC(fmt.Sprintf("__deleted__:%d:", blobType))
}

func (c *ScanCache) DelColoured(blobType resources.Type, blobCsum objects.MAC) error {
	return c.delete("__deleted__", fmt.Sprintf("%d:%x", blobType, blobCsum))
}

func (c *ScanCache) PutPackfile(packfile objects.MAC, data []byte) error {
	return c.put("__packfile__", fmt.Sprintf("%x", packfile), data)
}

func (c *ScanCache) HasPackfile(packfile objects.MAC) (bool, error) {
	return c.has("__packfile__", fmt.Sprintf("%x", packfile))
}

func (c *ScanCache) DelPackfile(packfile objects.MAC) error {
	return c.delete("__packfile__", fmt.Sprintf("%x", packfile))
}

func (c *ScanCache) GetPackfiles() iter.Seq2[objects.MAC, []byte] {
	return c.getObjectsWithMAC("__packfile__:")
}

func (c *ScanCache) PutConfiguration(key string, data []byte) error {
	return c.put("__configuration__", key, data)
}

func (c *ScanCache) GetConfiguration(key string) ([]byte, error) {
	return c.get("__configuration__", key)
}

func (c *ScanCache) GetConfigurations() iter.Seq[[]byte] {
	return c.getObjects("__configuration__:")
}

// Those two are only to construct deltas, when working with the local state we
// do the actual deletion.
func (c *ScanCache) PutDeleted(typ uint8, blobCsum objects.MAC, data []byte) error {
	return c.put("__deleted2__", fmt.Sprintf("%d:%x", typ, blobCsum), data)
}

func (c *ScanCache) GetDeletedEntries() iter.Seq[[]byte] {
	return c.getObjects("__deleted2__:")
}
