package packer

import (
	"crypto/sha256"
	"errors"
	"io"
	"testing"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/stretchr/testify/require"
)

var errWrite = errors.New("injected write failure")

// failAfterWriter accepts writes until `limit` bytes have been written, then
// fails every write that would go past it.
type failAfterWriter struct {
	limit   int
	written int
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, errWrite
	}
	w.written += len(p)
	return len(p), nil
}

func (w *failAfterWriter) Close() error { return nil }

func identity(r io.Reader) (io.Reader, error) { return r, nil }

// newBarePackWriter builds a PackWriter writing straight to w, without the
// putter goroutine, so serializeIndex/serializeFooter can be driven alone.
func newBarePackWriter(t *testing.T, w io.WriteCloser, nblobs int) *PackWriter {
	t.Helper()
	pc := newPackingCache(t)
	for i := 0; i < nblobs; i++ {
		blob := Blob{
			Type:    resources.RT_CHUNK,
			Version: versioning.FromString("1.0.0"),
			MAC:     objects.MAC{byte(i + 1)},
			Offset:  uint64(i * 10),
			Length:  10,
		}
		data, err := blob.Serialize()
		require.NoError(t, err)
		require.NoError(t, pc.PutIndexBlob(blob.Type, blob.MAC, data))
	}
	return &PackWriter{encoder: identity, hasher: sha256.New(), Index: pc, writer: w}
}

func TestSerializeIndexWriterFails(t *testing.T) {
	pw := newBarePackWriter(t, &failAfterWriter{limit: 0}, 3)
	require.Error(t, pw.serializeIndex())
}

func TestSerializeIndexCorruptEntry(t *testing.T) {
	pw := newBarePackWriter(t, &failAfterWriter{limit: 1 << 20}, 0)
	require.NoError(t, pw.Index.PutIndexBlob(resources.RT_CHUNK, objects.MAC{0x01}, []byte{0xc1}))
	require.Error(t, pw.serializeIndex())
}

func TestSerializeIndexWritesAllRecords(t *testing.T) {
	w := &failAfterWriter{limit: 1 << 20}
	pw := newBarePackWriter(t, w, 3)
	require.NoError(t, pw.serializeIndex())
	require.Equal(t, 3*BLOB_RECORD_SIZE, w.written)
}

func TestSerializeFooterWriterFails(t *testing.T) {
	pw := newBarePackWriter(t, &failAfterWriter{limit: 0}, 0)
	require.Error(t, pw.serializeFooter())
}

func TestSerializeFooterLengthWriteFails(t *testing.T) {
	// The footer itself fits; the trailing length does not.
	w := &failAfterWriter{limit: FOOTER_SIZE}
	pw := newBarePackWriter(t, w, 0)
	require.ErrorIs(t, pw.serializeFooter(), errWrite)
	require.Equal(t, FOOTER_SIZE, w.written)
}

func TestSerializeFooterEncoderFails(t *testing.T) {
	pw := newBarePackWriter(t, &failAfterWriter{limit: 1 << 20}, 0)
	pw.encoder = func(io.Reader) (io.Reader, error) { return nil, errWrite }
	require.ErrorIs(t, pw.serializeFooter(), errWrite)
}

func TestSerializeFooterWritesFooterAndLength(t *testing.T) {
	w := &failAfterWriter{limit: 1 << 20}
	pw := newBarePackWriter(t, w, 0)
	require.NoError(t, pw.serializeFooter())
	require.Equal(t, FOOTER_SIZE+4, w.written)
}

func TestWriteBlobWriterFails(t *testing.T) {
	pw := newBarePackWriter(t, &failAfterWriter{limit: 0}, 0)
	err := pw.WriteBlob(resources.RT_CHUNK, versioning.FromString("1.0.0"), objects.MAC{0x01}, []byte("data"), 0)
	require.ErrorIs(t, err, errWrite)

	// A failed blob is neither indexed nor counted.
	require.Zero(t, pw.Footer.Count)
	require.Zero(t, pw.Size())
	for range pw.Index.GetIndexesBlob() {
		t.Fatal("failed blob was indexed")
	}
}

func TestSerializeIndexLastWriteFails(t *testing.T) {
	// The writer accepts everything but the final field of the last record.
	pw := newBarePackWriter(t, &failAfterWriter{limit: 3*BLOB_RECORD_SIZE - 1}, 3)
	require.Error(t, pw.serializeIndex())
}
