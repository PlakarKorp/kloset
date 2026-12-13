package dirpack

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/stretchr/testify/require"
)

func frame(typ Type, payload []byte, mac objects.MAC) []byte {
	var b bytes.Buffer
	b.WriteByte(byte(typ))
	binary.Write(&b, binary.LittleEndian, uint32(len(payload)+len(mac)))
	b.Write(payload)
	b.Write(mac[:])
	return b.Bytes()
}

func TestWriterWrite(t *testing.T) {
	var mac1, mac2 objects.MAC
	for i := range mac1 {
		mac1[i] = byte(i)
		mac2[i] = byte(0xff - i)
	}

	type rec struct {
		typ     Type
		payload []byte
		mac     objects.MAC
	}

	tests := []struct {
		name string
		recs []rec
	}{
		{"file", []rec{{TypeFile, []byte("file entry"), mac1}}},
		{"directory", []rec{{TypeDirectory, []byte("dir entry"), mac2}}},
		{"empty payload", []rec{{TypeFile, nil, mac1}}},
		{"sequence", []rec{
			{TypeDirectory, []byte("first"), mac1},
			{TypeFile, []byte("second"), mac2},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got, want bytes.Buffer
			w := NewWriter(&got)
			for _, r := range tt.recs {
				require.NoError(t, w.Write(r.typ, r.payload, r.mac))
				want.Write(frame(r.typ, r.payload, r.mac))
			}
			require.Equal(t, want.Bytes(), got.Bytes())
		})
	}
}

var errShort = errors.New("short write")

// limitedWriter accepts n bytes and then fails.
type limitedWriter struct{ n int }

func (w *limitedWriter) Write(p []byte) (int, error) {
	if len(p) > w.n {
		k := w.n
		w.n = 0
		return k, errShort
	}
	w.n -= len(p)
	return len(p), nil
}

func TestWriterWriteError(t *testing.T) {
	payload := []byte("payload")
	var mac objects.MAC
	full := len(frame(TypeFile, payload, mac))

	// fail in the type, the length, the payload and the mac.
	for _, n := range []int{0, 1, 5, full - 1} {
		w := NewWriter(&limitedWriter{n: n})
		require.ErrorIs(t, w.Write(TypeFile, payload, mac), errShort, "after %d bytes", n)
	}
}
