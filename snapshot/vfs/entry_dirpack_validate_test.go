package vfs

import (
	"bytes"
	"testing"

	"github.com/PlakarKorp/kloset/dirpack"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// encodeDirpackEntry frames an entry the way a dirpack object stores it:
// a type byte, a size, the msgpack body, then the entry MAC.
func encodeDirpackEntry(t *testing.T, e *Entry) []byte {
	t.Helper()

	body, err := msgpack.Marshal(e)
	require.NoError(t, err)

	var buf bytes.Buffer
	require.NoError(t, dirpack.NewWriter(&buf).Write(dirpack.TypeFile, body, e.MAC))
	return buf.Bytes()
}
