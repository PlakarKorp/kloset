// Package dirpack implements the encoding of dirpacks: the serialized
// listing of the direct children of one directory of a snapshot.
//
// A dirpack is a sequence of frames, each encoded in TLV: the type is one
// byte, the length is a 32 bit little-endian unsigned integer, and the
// data follows, all without padding.  The data is the entry payload
// followed by its MAC; the length covers both.
package dirpack

import (
	"encoding/binary"
	"errors"
	"io"
	"iter"
	"math"

	"github.com/PlakarKorp/kloset/objects"
)

// ErrOutOfRange indicates a frame too big to be encoded.
var ErrOutOfRange = errors.New("out of range")

// FrameHeader is just for documentation; it is hand-de/serialized.
type FrameHeader struct {
	Type   uint8  // Entry type (directory, file, xattr, etc.)
	Length uint32 // Length of the payload following this header
}

// Type is the type of the entry held by a frame.
type Type uint8

const (
	TypeDirectory Type = 1
	TypeFile      Type = 2
)

// Writer writes dirpack frames to an underlying io.Writer.
type Writer struct {
	w io.Writer
}

// NewWriter returns a Writer that writes frames to w.
func NewWriter(w io.Writer) *Writer {
	return &Writer{w: w}
}

// Write writes one frame holding payload and its mac.
func (w *Writer) Write(typ Type, payload []byte, mac objects.MAC) error {
	overflowCheck := uint64(len(payload)) + uint64(len(mac))
	if overflowCheck > math.MaxUint32 {
		return ErrOutOfRange
	}

	tot := uint32(overflowCheck)
	endian := binary.LittleEndian
	if err := binary.Write(w.w, endian, typ); err != nil {
		return err
	}
	if err := binary.Write(w.w, endian, tot); err != nil {
		return err
	}
	if _, err := w.w.Write(payload); err != nil {
		return err
	}
	_, err := w.w.Write(mac[:])
	return err
}

// Record is one frame of a dirpack.
type Record struct {
	Type    Type
	Payload []byte
	MAC     objects.MAC
}

// Reader reads dirpack frames from an underlying io.Reader.
type Reader struct {
	r io.Reader
}

// NewReader returns a Reader that reads frames from r.
func NewReader(r io.Reader) *Reader {
	return &Reader{r: r}
}

// All iterates the records until the end of the stream.  It stops on
// the first error; yields io.ErrUnexpectedEOF if a stream ends inside
// a frame.
func (r *Reader) All() iter.Seq2[Record, error] {
	return func(yield func(Record, error) bool) {
		for {
			rec, err := r.next()
			if errors.Is(err, io.EOF) {
				return
			}
			if !yield(rec, err) || err != nil {
				return
			}
		}
	}
}

func (r *Reader) next() (Record, error) {
	var rec Record
	endian := binary.LittleEndian
	if err := binary.Read(r.r, endian, &rec.Type); err != nil {
		return rec, err
	}

	var siz uint32
	if err := binary.Read(r.r, endian, &siz); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return rec, err
	}

	n := int64(siz - uint32(len(rec.MAC)))
	payload, err := io.ReadAll(io.LimitReader(r.r, n))
	if err != nil {
		return rec, err
	}
	if int64(len(payload)) < n {
		return rec, io.ErrUnexpectedEOF
	}
	rec.Payload = payload

	if _, err := io.ReadFull(r.r, rec.MAC[:]); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return rec, err
	}
	return rec, nil
}
