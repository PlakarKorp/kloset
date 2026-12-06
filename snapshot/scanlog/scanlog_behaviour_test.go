package scanlog_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot/scanlog"
	"github.com/stretchr/testify/require"
)

func TestNewFailsOnUnusablePath(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-dir")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0600))

	sl, err := scanlog.New(filepath.Join(file, "sub"))
	require.Error(t, err)
	require.Nil(t, sl)
}

func TestPutDirectorySummary(t *testing.T) {
	sl := newScanLog(t)
	defer sl.Close()

	require.NoError(t, sl.PutDirectory("/a", objects.MAC{1}, []byte("dir a")))
	require.NoError(t, sl.PutFile("/a/f", "text/plain", objects.MAC{2}, []byte("file f"), nil))
	require.NoError(t, sl.PutDirectory("/a/sub", objects.MAC{3}, []byte("dir sub")))

	require.NoError(t, sl.PutDirectorySummary("/a/sub", []byte("summary of sub")))

	got := map[string][]byte{}
	for e, err := range sl.ListDirectPathnames("/a", false) {
		require.NoError(t, err)
		got[e.Path] = e.Summary
	}
	require.Equal(t, []byte("summary of sub"), got["/a/sub"])
	require.Nil(t, got["/a/f"])

	// the payload is untouched
	payload, err := sl.GetDirectory("/a/sub")
	require.NoError(t, err)
	require.Equal(t, []byte("dir sub"), payload)

	// updating again replaces the summary
	require.NoError(t, sl.PutDirectorySummary("/a/sub", []byte("v2")))
	for e, err := range sl.ListDirectPathnames("/a", false) {
		require.NoError(t, err)
		if e.Path == "/a/sub" {
			require.Equal(t, []byte("v2"), e.Summary)
		}
	}
}

func TestPutDirectorySummaryRequiresDirectory(t *testing.T) {
	sl := newScanLog(t)
	defer sl.Close()

	// never recorded
	require.Error(t, sl.PutDirectorySummary("/missing", []byte("s")))

	// a file is not a directory
	require.NoError(t, sl.PutFile("/f", "", objects.MAC{1}, []byte("f"), nil))
	require.Error(t, sl.PutDirectorySummary("/f", []byte("s")))
}

func TestHas(t *testing.T) {
	sl := newScanLog(t)
	defer sl.Close()

	require.NoError(t, sl.PutDirectory("/d", objects.MAC{1}, []byte("d")))
	require.NoError(t, sl.PutFile("/d/f", "", objects.MAC{2}, []byte("f"), nil))
	require.NoError(t, sl.PutPathMAC(scanlog.KindError, "/d/err", objects.MAC{3}))

	for p, want := range map[string]bool{
		"/d":     true,
		"/d/f":   true,
		"/d/err": false, // errors and xattrs are not scanned entries
		"/nope":  false,
		"/d/":    false,
	} {
		ok, err := sl.Has(p)
		require.NoError(t, err)
		require.Equal(t, want, ok, p)
	}
}

func TestMoreErrorsAfterClose(t *testing.T) {
	sl := newScanLog(t)
	require.NoError(t, sl.Close())

	_, err := sl.Has("/x")
	require.Error(t, err)

	require.Error(t, sl.PutDirectorySummary("/x", []byte("s")))

	n := 0
	for e, err := range sl.ListPathnames("/", false) {
		require.Nil(t, e)
		require.Error(t, err)
		n++
	}
	require.Equal(t, 1, n)

	n = 0
	for _, err := range sl.ListPathnameEntries("/", true) {
		require.Error(t, err)
		n++
	}
	require.Equal(t, 1, n)
}
