package encryption_test

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"sync"
	"testing"

	enc "github.com/PlakarKorp/kloset/encryption"
	"github.com/stretchr/testify/require"
)

// EncryptStream recycles its frame buffers across streams. Streams with
// different ChunkSize values, run concurrently, must still round-trip: a
// recycled buffer that is too small must not be reused, and one stream's
// buffer must never be shared with another stream in flight.
func TestEncryptStreamPooledBuffersRoundTrip(t *testing.T) {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	small := enc.NewDefaultConfiguration()
	small.ChunkSize = 1024
	large := enc.NewDefaultConfiguration()
	large.ChunkSize = 256 * 1024

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			config := small
			if i%2 == 0 {
				config = large
			}
			payload := make([]byte, 1+i*7919)
			if _, err := rand.Read(payload); err != nil {
				errs <- err
				return
			}

			encRd, err := enc.EncryptStream(config, key, bytes.NewReader(payload))
			if err != nil {
				errs <- err
				return
			}
			ciphertext, err := io.ReadAll(encRd)
			if err != nil {
				errs <- err
				return
			}

			decRd, err := enc.DecryptStream(config, key, io.NopCloser(bytes.NewReader(ciphertext)))
			if err != nil {
				errs <- err
				return
			}
			plain, err := io.ReadAll(decRd)
			if err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(payload, plain) {
				errs <- fmt.Errorf("stream %d (chunk size %d): round trip mismatch", i, config.ChunkSize)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}
