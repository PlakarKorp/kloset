package encryption_test

import (
	"bytes"
	"io"
	"testing"

	enc "github.com/PlakarKorp/kloset/encryption"
	"github.com/stretchr/testify/require"
)

func encryptAll(t *testing.T, cfg *enc.Configuration, key, data []byte) []byte {
	t.Helper()
	rd, err := enc.EncryptStream(cfg, key, bytes.NewReader(data))
	require.NoError(t, err)
	out, err := io.ReadAll(rd)
	require.NoError(t, err)
	return out
}

// A trailing frame too short to even hold a nonce and tag is corruption and
// must be reported, after the valid frames before it were delivered.
func TestDecryptStreamTruncatedTrailingFrame(t *testing.T) {
	cfg := enc.NewDefaultConfiguration()
	cfg.ChunkSize = 64
	key := defaultKey()

	plain := bytes.Repeat([]byte("x"), 2*cfg.ChunkSize)
	ct := encryptAll(t, cfg, key, plain)

	frame := cfg.ChunkSize + enc.AESGCMSIV_OVERHEAD
	header := len(ct) - 2*frame
	truncated := ct[:header+frame+5]

	rd, err := enc.DecryptStream(cfg, key, io.NopCloser(bytes.NewReader(truncated)))
	require.NoError(t, err)
	got, err := io.ReadAll(rd)
	require.ErrorContains(t, err, "too short")
	require.Equal(t, plain[:cfg.ChunkSize], got)
}

// A tampered frame must fail authentication rather than yield altered data.
func TestDecryptStreamTamperedFrame(t *testing.T) {
	cfg := enc.NewDefaultConfiguration()
	key := defaultKey()

	ct := encryptAll(t, cfg, key, []byte("attack at dawn"))
	ct[len(ct)-1] ^= 0x01

	rd, err := enc.DecryptStream(cfg, key, io.NopCloser(bytes.NewReader(ct)))
	require.NoError(t, err)
	_, err = io.ReadAll(rd)
	require.Error(t, err)
}

func TestSubkeyAlgorithmsRejectBadKeys(t *testing.T) {
	shortKey := []byte("too short")
	subkey := bytes.Repeat([]byte{0x42}, 32)

	for _, algo := range []string{"AES256-GCM", "AES256-KW"} {
		t.Run(algo, func(t *testing.T) {
			_, err := enc.EncryptSubkey(algo, shortKey, subkey)
			require.Error(t, err)

			_, err = enc.DecryptSubkey(algo, shortKey, bytes.NewReader(make([]byte, 64)))
			require.Error(t, err)

			cfg := enc.NewDefaultConfiguration()
			cfg.SubKeyAlgorithm = algo
			_, err = enc.EncryptStream(cfg, shortKey, bytes.NewReader([]byte("data")))
			require.Error(t, err)

			// Round trip with GCM-wrapped and KW-wrapped subkeys alike.
			ct := encryptAll(t, cfg, defaultKey(), []byte("payload"))
			rd, err := enc.DecryptStream(cfg, defaultKey(), io.NopCloser(bytes.NewReader(ct)))
			require.NoError(t, err)
			got, err := io.ReadAll(rd)
			require.NoError(t, err)
			require.Equal(t, []byte("payload"), got)

			// And the wrong main key is refused when unwrapping the subkey.
			wrong := bytes.Repeat([]byte{0x01}, 32)
			_, err = enc.DecryptStream(cfg, wrong, io.NopCloser(bytes.NewReader(ct)))
			require.Error(t, err)
		})
	}
}
