package dirpack

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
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

func macOf(b byte) objects.MAC {
	var mac objects.MAC
	for i := range mac {
		mac[i] = b + byte(i)
	}
	return mac
}

// collect drains the records and errors All yields from rd.
func collect(rd io.Reader) ([]Record, []error) {
	var recs []Record
	var errs []error
	for rec, err := range NewReader(rd).All() {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		recs = append(recs, rec)
	}
	return recs, errs
}

var cases = []struct {
	name string
	recs []Record
}{
	{"file", []Record{{Type: TypeFile, Payload: []byte("file entry"), MAC: macOf(1)}}},
	{"directory", []Record{{Type: TypeDirectory, Payload: []byte("dir entry"), MAC: macOf(2)}}},
	{"empty payload", []Record{{Type: TypeFile, Payload: []byte{}, MAC: macOf(3)}}},
	{"sequence", []Record{
		{Type: TypeDirectory, Payload: []byte("first"), MAC: macOf(4)},
		{Type: TypeFile, Payload: []byte("second"), MAC: macOf(5)},
	}},
}

func TestWriterWrite(t *testing.T) {
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			var got, want bytes.Buffer
			w := NewWriter(&got)
			for _, r := range tt.recs {
				require.NoError(t, w.Write(r.Type, r.Payload, r.MAC))
				want.Write(frame(r.Type, r.Payload, r.MAC))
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

func TestReaderRoundTrip(t *testing.T) {
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf)
			for _, r := range tt.recs {
				require.NoError(t, w.Write(r.Type, r.Payload, r.MAC))
			}

			recs, errs := collect(&buf)
			require.Empty(t, errs)
			require.Equal(t, tt.recs, recs)
		})
	}
}

func TestReaderEmpty(t *testing.T) {
	recs, errs := collect(bytes.NewReader(nil))
	require.Empty(t, recs)
	require.Empty(t, errs)
}

// A stream cut anywhere inside a frame yields the records before it, then
// io.ErrUnexpectedEOF.
func TestReaderTruncated(t *testing.T) {
	first := frame(TypeFile, []byte("first"), macOf(1))
	second := frame(TypeFile, []byte("second"), macOf(2))

	for cut := 1; cut < len(second); cut++ {
		raw := append(append([]byte{}, first...), second[:cut]...)
		recs, errs := collect(bytes.NewReader(raw))
		require.Len(t, recs, 1, "cut at %d", cut)
		require.Len(t, errs, 1, "cut at %d", cut)
		require.ErrorIs(t, errs[0], io.ErrUnexpectedEOF, "cut at %d", cut)
	}
}

type errReader struct{ err error }

func (e *errReader) Read([]byte) (int, error) { return 0, e.err }

func TestReaderError(t *testing.T) {
	errBoom := errors.New("boom")
	first := frame(TypeFile, []byte("first"), macOf(1))

	// fail in the type, the length, the payload and the mac.
	for _, cut := range []int{len(first), len(first) + 1, len(first) + 6, 2*len(first) - 1} {
		raw := append(append([]byte{}, first...), first...)
		_, errs := collect(io.MultiReader(bytes.NewReader(raw[:cut]), &errReader{errBoom}))
		require.Len(t, errs, 1, "cut at %d", cut)
		require.ErrorIs(t, errs[0], errBoom, "cut at %d", cut)
	}
}

// Breaking out of All leaves the following records unread.
func TestReaderStopsOnBreak(t *testing.T) {
	second := frame(TypeFile, []byte("b"), macOf(2))
	rd := bytes.NewReader(append(frame(TypeFile, []byte("a"), macOf(1)), second...))
	for _, err := range NewReader(rd).All() {
		require.NoError(t, err)
		break
	}
	require.Equal(t, len(second), rd.Len())
}
