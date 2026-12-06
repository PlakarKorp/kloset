package scanlog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A corrupted MAC must be reported, like GetPathMAC does, rather than
// silently cutting the listing short.
func TestListPathMACsFromInvalidMAC(t *testing.T) {
	sl, err := New(t.TempDir())
	require.NoError(t, err)
	defer sl.Close()

	_, err = sl.db.Exec(`INSERT INTO pathmacs (kind, path, parent, mac) VALUES (?, ?, ?, ?)`,
		int(KindError), "/a/bad", "/a", []byte{1, 2, 3})
	require.NoError(t, err)

	_, err = sl.GetPathMAC(KindError, "/a/bad")
	require.Error(t, err)

	var errs []error
	for _, err := range sl.ListPathMACsFrom(KindError, "/a/") {
		if err != nil {
			errs = append(errs, err)
		}
	}
	require.Len(t, errs, 1)
}
