package packer_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository/packer"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/stretchr/testify/require"
)

var errInjected = errors.New("injected failure")

// newLoggingKContext is newTestKContext with a logger that can actually log:
// the error paths under test call Logger().Error.
func newLoggingKContext(t *testing.T) *kcontext.KContext {
	t.Helper()
	ctx := newTestKContext(t)
	ctx.SetLogger(logging.NewLogger(io.Discard, io.Discard))
	return ctx
}

// waitTimeout runs fn and fails the test if it does not return in time.
func waitTimeout(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

type parsedRecord struct {
	Type    resources.Type
	Version versioning.Version
	MAC     objects.MAC
	Offset  uint64
	Length  uint32
	Flags   uint32
}

// parsePtar decodes a packfile written by PackWriter with an identity encoder:
// blob data, then the index records, then the footer, then the footer length.
func parsePtar(t *testing.T, raw []byte) (packer.PackFooter, []parsedRecord) {
	t.Helper()
	require.GreaterOrEqual(t, len(raw), packer.FOOTER_SIZE+4)

	footerLen := binary.LittleEndian.Uint32(raw[len(raw)-4:])
	require.EqualValues(t, packer.FOOTER_SIZE, footerLen)

	var footer packer.PackFooter
	footerRaw := bytes.NewReader(raw[len(raw)-4-packer.FOOTER_SIZE : len(raw)-4])
	require.NoError(t, binary.Read(footerRaw, binary.LittleEndian, &footer.Timestamp))
	require.NoError(t, binary.Read(footerRaw, binary.LittleEndian, &footer.Count))
	require.NoError(t, binary.Read(footerRaw, binary.LittleEndian, &footer.IndexOffset))
	require.NoError(t, binary.Read(footerRaw, binary.LittleEndian, &footer.IndexMAC))
	require.NoError(t, binary.Read(footerRaw, binary.LittleEndian, &footer.Flags))

	index := raw[footer.IndexOffset : len(raw)-4-packer.FOOTER_SIZE]
	require.Len(t, index, int(footer.Count)*packer.BLOB_RECORD_SIZE)
	require.Equal(t, objects.MAC(sha256.Sum256(index)), footer.IndexMAC)

	var records []parsedRecord
	rd := bytes.NewReader(index)
	for rd.Len() > 0 {
		var r parsedRecord
		require.NoError(t, binary.Read(rd, binary.LittleEndian, &r))
		records = append(records, r)
	}
	return footer, records
}

func TestPackWriterFormat(t *testing.T) {
	ctx := newTestKContext(t)
	pc, err := ctx.GetCache().Packing()
	require.NoError(t, err)
	t.Cleanup(func() { pc.Close() })

	var out bytes.Buffer
	putter := func(pw *packer.PackWriter) error {
		_, err := io.Copy(&out, pw.Reader)
		return err
	}
	pw := packer.NewPackWriter(putter, identityEncoder, sha256Factory, pc)

	blobs := map[objects.MAC][]byte{
		{0x01}: []byte("one"),
		{0x02}: []byte("second blob"),
		{0x03}: []byte("3"),
	}
	for _, mac := range []objects.MAC{{0x01}, {0x02}, {0x03}} {
		require.NoError(t, pw.WriteBlob(resources.RT_CHUNK, versioning.FromString("1.0.0"), mac, blobs[mac], 7))
	}
	require.NoError(t, pw.Finalize())

	raw := out.Bytes()
	footer, records := parsePtar(t, raw)
	require.EqualValues(t, 3, footer.Count)
	require.EqualValues(t, len("one")+len("second blob")+len("3"), footer.IndexOffset)
	require.Len(t, records, 3)

	for _, r := range records {
		data, ok := blobs[r.MAC]
		require.True(t, ok, "unexpected MAC in index")
		require.Equal(t, resources.RT_CHUNK, r.Type)
		require.Equal(t, versioning.FromString("1.0.0"), r.Version)
		require.EqualValues(t, 7, r.Flags)
		require.Equal(t, data, raw[r.Offset:r.Offset+uint64(r.Length)])
	}
}

func TestNewPlatarPackerManagerCacheError(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, []byte("x"), 0o644))

	ctx := kcontext.NewKContext()
	ctx.SetCache(caching.NewManager(pebble.Constructor(notADir)))
	ctx.SetLogger(logging.NewLogger(nil, nil))

	mgr, err := packer.NewPlatarPackerManager(ctx, storage.NewConfiguration(), identityEncoder, sha256Factory, func(*packer.PackWriter) error { return nil })
	require.Error(t, err)
	require.Nil(t, mgr)
}

func TestPlatarPackerShutdownRefusesQueries(t *testing.T) {
	ctx := newTestKContext(t)
	flusher := func(pw *packer.PackWriter) error {
		_, err := io.ReadAll(pw.Reader)
		return err
	}
	mgr, err := packer.NewPlatarPackerManager(ctx, storage.NewConfiguration(), identityEncoder, sha256Factory, flusher)
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- mgr.Run() }()
	mgr.Wait()
	require.NoError(t, <-runErr)

	_, err = mgr.Exists(resources.RT_CHUNK, objects.MAC{0x01})
	require.ErrorIs(t, err, packer.ErrShutdown)
	_, err = mgr.InsertIfNotPresent(resources.RT_CHUNK, objects.MAC{0x01})
	require.ErrorIs(t, err, packer.ErrShutdown)
}

// Every blob Put before Wait ends up in the single packfile handed to the
// flusher, readable at the offsets its index records.
func TestPlatarPackerWritesAllBlobs(t *testing.T) {
	ctx := newTestKContext(t)

	var out bytes.Buffer
	flusher := func(pw *packer.PackWriter) error {
		_, err := io.Copy(&out, pw.Reader)
		return err
	}
	mgr, err := packer.NewPlatarPackerManager(ctx, storage.NewConfiguration(), identityEncoder, sha256Factory, flusher)
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- mgr.Run() }()

	blobs := map[objects.MAC][]byte{}
	for i := 0; i < 20; i++ {
		mac := objects.MAC{byte(i), 0xAA}
		data := bytes.Repeat([]byte{byte(i)}, i+1)
		blobs[mac] = data
		inserted, err := mgr.InsertIfNotPresent(resources.RT_CHUNK, mac)
		require.NoError(t, err)
		require.False(t, inserted)
		require.NoError(t, mgr.Put(0, resources.RT_CHUNK, mac, data, false))
	}

	mgr.Wait()
	require.NoError(t, <-runErr)

	raw := out.Bytes()
	footer, records := parsePtar(t, raw)
	require.EqualValues(t, len(blobs), footer.Count)
	for _, r := range records {
		require.Equal(t, blobs[r.MAC], raw[r.Offset:r.Offset+uint64(r.Length)])
		delete(blobs, r.MAC)
	}
	require.Empty(t, blobs)
}

// When the packfile cannot be stored, the failure must be reported and Wait
// must still return.
func TestPlatarPackerFlushFailure(t *testing.T) {
	ctx := newLoggingKContext(t)
	flusher := func(pw *packer.PackWriter) error {
		return errInjected
	}
	mgr, err := packer.NewPlatarPackerManager(ctx, storage.NewConfiguration(), identityEncoder, sha256Factory, flusher)
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- mgr.Run() }()

	// The Put itself may or may not be refused depending on timing.
	_ = mgr.Put(0, resources.RT_CHUNK, objects.MAC{0x01}, []byte("data"), false)

	waitTimeout(t, "Wait", mgr.Wait)
	require.Error(t, <-runErr)
}

// A blob that cannot be written after Put accepted it must not be silently
// dropped: like the seq packer, the failure has to reach the caller, through
// Run's result or the application context.
func TestPlatarPackerBlobWriteFailure(t *testing.T) {
	ctx := newLoggingKContext(t)
	var mu sync.Mutex
	calls := 0
	encoder := func(r io.Reader) (io.Reader, error) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return nil, errInjected
		}
		return r, nil
	}
	flusher := func(pw *packer.PackWriter) error {
		_, err := io.ReadAll(pw.Reader)
		return err
	}
	mgr, err := packer.NewPlatarPackerManager(ctx, storage.NewConfiguration(), encoder, sha256Factory, flusher)
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- mgr.Run() }()

	require.NoError(t, mgr.Put(0, resources.RT_CHUNK, objects.MAC{0x01}, []byte("data"), false))
	waitTimeout(t, "Wait", mgr.Wait)

	err = <-runErr
	if err == nil {
		err = context.Cause(ctx)
	}
	require.ErrorIs(t, err, errInjected)
}
