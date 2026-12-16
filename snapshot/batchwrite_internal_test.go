package snapshot

import (
	"fmt"
	"sync"
	"testing"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot/scanlog"
	"github.com/stretchr/testify/require"
)

func newBatchTestContext(t *testing.T) (*sourceContext, *scanlog.ScanLog) {
	t.Helper()
	sl, err := scanlog.New(t.TempDir())
	require.NoError(t, err)
	return &sourceContext{scanLog: sl, vfsEntBatch: sl.NewBatch()}, sl
}

func TestBatchWriteConcurrentFlush(t *testing.T) {
	sc, sl := newBatchTestContext(t)
	defer sl.Close()

	const workers, perWorker = 8, 700
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range perWorker {
				p := fmt.Sprintf("/w%d/f%d", w, i)
				require.NoError(t, sc.batchRecordEntry(scanlog.KindFile, p, "text/plain", objects.MAC{1}, []byte(p), nil))
				require.NoError(t, sc.batchPathMAC(scanlog.KindError, p, objects.MAC{2}))
			}
		})
	}
	wg.Wait()
	require.NoError(t, sc.flushBatch())

	for w := range workers {
		for i := range perWorker {
			p := fmt.Sprintf("/w%d/f%d", w, i)
			got, err := sl.GetFile(p)
			require.NoError(t, err)
			require.Equal(t, []byte(p), got)

			mac, err := sl.GetPathMAC(scanlog.KindError, p)
			require.NoError(t, err)
			require.Equal(t, objects.MAC{2}, mac)
		}
	}
}

// A batch that fails to commit is dropped.  All following commits must not
// proceed and return the previous error.  The final flush as well.
func TestBatchWriteCommitFailureFailsFlush(t *testing.T) {
	sc, sl := newBatchTestContext(t)

	for i := range 999 {
		require.NoError(t, sc.batchRecordEntry(scanlog.KindFile, fmt.Sprintf("/f%d", i), "", objects.MAC{1}, []byte("x"), nil))
	}

	require.NoError(t, sl.Close())
	require.Error(t, sc.batchPathMAC(scanlog.KindError, "/f0", objects.MAC{2}))

	// The next batch is empty
	require.Equal(t, uint32(0), sc.vfsEntBatch.Count())
	for i := range 999 {
		require.NoError(t, sc.batchRecordEntry(scanlog.KindFile, fmt.Sprintf("/f%d", i), "", objects.MAC{1}, []byte("x"), nil))
	}
	// Next commit must error out
	require.Error(t, sc.batchPathMAC(scanlog.KindError, "42", objects.MAC{42}))

	// Final flush must also error out
	require.Error(t, sc.flushBatch())
}
