package compression_test

import (
	"errors"
	"io"
	"testing"
	"testing/iotest"

	cprss "github.com/PlakarKorp/kloset/compression"
	"github.com/stretchr/testify/require"
)

// A read error on the source must surface to the consumer of the compressed
// stream instead of producing a silently truncated output.
func TestDeflateStreamPropagatesSourceError(t *testing.T) {
	errSource := errors.New("source failed")

	for _, algo := range []string{"GZIP", "LZ4", "ZSTD", "SNAPPY"} {
		t.Run(algo, func(t *testing.T) {
			r, err := cprss.DeflateStream(algo, iotest.ErrReader(errSource))
			require.NoError(t, err)

			_, err = io.ReadAll(r)
			require.ErrorIs(t, err, errSource)
		})
	}
}
