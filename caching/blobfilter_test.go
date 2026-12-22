package caching_test

import (
	"crypto/rand"
	"sync"
	"testing"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/stretchr/testify/require"
)

func randomMACs(t *testing.T, n int) []objects.MAC {
	t.Helper()
	macs := make([]objects.MAC, n)
	for i := range macs {
		_, err := rand.Read(macs[i][:])
		require.NoError(t, err)
	}
	return macs
}

func TestBlobFilterSize(t *testing.T) {
	for size, bits := range map[uint64]uint64{
		0:          64,
		8:          64,
		9:          128,
		16:         128,
		1000:       8192,
		16 << 20:   1 << 27,
		16<<20 + 1: 1 << 28,
	} {
		require.Equal(t, bits, caching.NewBlobFilter(size).Bits(), "size %d", size)
	}
}

func TestBlobFilterNoFalseNegativesConcurrent(t *testing.T) {
	f := caching.NewBlobFilter(128 << 10)
	macs := randomMACs(t, 50_000)

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; i < len(macs); i += 8 {
				f.Add(resources.RT_CHUNK, macs[i])
			}
		})
	}
	wg.Wait()

	for _, mac := range macs {
		require.True(t, f.MayContain(resources.RT_CHUNK, mac))
	}
	require.EqualValues(t, len(macs), f.Count())
}

func TestBlobFilterFalsePositiveRate(t *testing.T) {
	// 128 KiB (2^20 bits) at 10 bits per entry.
	f := caching.NewBlobFilter(128 << 10)
	for _, mac := range randomMACs(t, 100_000) {
		f.Add(resources.RT_CHUNK, mac)
	}

	fp := 0
	probes := randomMACs(t, 100_000)
	for _, mac := range probes {
		if f.MayContain(resources.RT_CHUNK, mac) {
			fp++
		}
	}
	require.Less(t, float64(fp)/float64(len(probes)), 0.03)
}

func TestBlobFilterTypeMatters(t *testing.T) {
	f := caching.NewBlobFilter(128 << 10)
	macs := randomMACs(t, 1000)
	for _, mac := range macs {
		f.Add(resources.RT_CHUNK, mac)
	}

	hits := 0
	for _, mac := range macs {
		if f.MayContain(resources.RT_OBJECT, mac) {
			hits++
		}
	}
	require.Less(t, hits, 50)
}
