package caching

import (
	"fmt"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/google/uuid"
)

type CheckCache struct {
	kvcache
}

func newCheckCache(cons Constructor) (*CheckCache, error) {
	cache, err := cons(CACHE_VERSION, "check", uuid.NewString(), DeleteOnClose)
	if err != nil {
		return nil, err
	}

	return &CheckCache{kvcache{cache}}, nil
}

func (c *CheckCache) PutPackfileStatus(mac objects.MAC, err []byte) error {
	return c.put("__packfile__", fmt.Sprintf("%x", mac), err)
}

func (c *CheckCache) GetPackfileStatus(mac objects.MAC) ([]byte, error) {
	return c.get("__packfile__", fmt.Sprintf("%x", mac))
}

func (c *CheckCache) PutVFSStatus(mac objects.MAC, pathname string, fast bool, err []byte) error {
	return c.put("__vfs__", checkKey(mac, fast)+":"+pathname, err)
}

func (c *CheckCache) GetVFSStatus(mac objects.MAC, pathname string, fast bool) ([]byte, error) {
	return c.get("__vfs__", checkKey(mac, fast)+":"+pathname)
}

func (c *CheckCache) PutVFSEntryStatus(mac objects.MAC, fast bool, err []byte) error {
	return c.put("__vfs_entry__", checkKey(mac, fast), err)
}

func (c *CheckCache) GetVFSEntryStatus(mac objects.MAC, fast bool) ([]byte, error) {
	return c.get("__vfs_entry__", checkKey(mac, fast))
}

func (c *CheckCache) PutObjectStatus(mac objects.MAC, fast bool, err []byte) error {
	return c.put("__object__", checkKey(mac, fast), err)
}

func (c *CheckCache) GetObjectStatus(mac objects.MAC, fast bool) ([]byte, error) {
	return c.get("__object__", checkKey(mac, fast))
}

func (c *CheckCache) PutChunkStatus(mac objects.MAC, fast bool, err []byte) error {
	return c.put("__chunk__", checkKey(mac, fast), err)
}

func (c *CheckCache) GetChunkStatus(mac objects.MAC, fast bool) ([]byte, error) {
	return c.get("__chunk__", checkKey(mac, fast))
}

func checkKey(mac objects.MAC, fast bool) string {
	if fast {
		return fmt.Sprintf("fast:%x", mac)
	}
	return fmt.Sprintf("%x", mac)
}
