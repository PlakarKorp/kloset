package packer_test

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/packfile"
	"github.com/PlakarKorp/kloset/repository/packer"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/stretchr/testify/require"
)

func newSeqContext(t *testing.T) *kcontext.KContext {
	t.Helper()
	ctx := kcontext.NewKContext()
	ctx.MaxConcurrency = 2
	ctx.SetLogger(logging.NewLogger(io.Discard, io.Discard))
	t.Cleanup(func() { ctx.Close() })
	return ctx
}

// runSeq starts Run in the background and returns a function that calls Wait
// (with a timeout) and returns Run's result.
func runSeq(t *testing.T, mgr packer.PackerManagerInt) func() error {
	t.Helper()
	runErr := make(chan error, 1)
	go func() { runErr <- mgr.Run() }()
	return func() error {
		waitTimeout(t, "Wait", mgr.Wait)
		return <-runErr
	}
}

// failingPackfile wraps a real packfile and fails AddBlob for non-padding
// blobs.
type failingPackfile struct {
	packfile.Packfile
}

func (p *failingPackfile) AddBlob(t resources.Type, v versioning.Version, mac objects.MAC, data []byte, flags uint32) error {
	if t == resources.RT_RANDOM {
		return p.Packfile.AddBlob(t, v, mac, data, flags)
	}
	return errInjected
}

func TestSeqPackerFlushFailureCancelsContext(t *testing.T) {
	ctx := newSeqContext(t)
	flusher := func(packfile.Packfile) error { return errInjected }

	mgr := packer.NewSeqPackerManager(ctx, storage.NewConfiguration(), identityEncoder, newTestPackfileFactory(), sha256Factory, flusher)
	wait := runSeq(t, mgr)

	mac := objects.MAC{0x01}
	inserted, err := mgr.InsertIfNotPresent(resources.RT_CHUNK, mac)
	require.NoError(t, err)
	require.False(t, inserted)
	require.NoError(t, mgr.Put(0, resources.RT_CHUNK, mac, []byte("data"), false))

	require.NoError(t, wait())
	require.ErrorIs(t, context.Cause(ctx), errInjected)
}

func TestSeqPackerFlushedBlobsLeaveInflight(t *testing.T) {
	ctx := newSeqContext(t)
	var mu sync.Mutex
	var flushed []packfile.Packfile
	flusher := func(pf packfile.Packfile) error {
		mu.Lock()
		defer mu.Unlock()
		flushed = append(flushed, pf)
		return nil
	}

	mgr := packer.NewSeqPackerManager(ctx, storage.NewConfiguration(), identityEncoder, newTestPackfileFactory(), sha256Factory, flusher)
	wait := runSeq(t, mgr)

	mac := objects.MAC{0x02}
	_, err := mgr.InsertIfNotPresent(resources.RT_CHUNK, mac)
	require.NoError(t, err)
	require.NoError(t, mgr.Put(0, resources.RT_CHUNK, mac, []byte("data"), true))

	require.NoError(t, wait())
	require.NoError(t, ctx.Err())

	exists, err := mgr.Exists(resources.RT_CHUNK, mac)
	require.NoError(t, err)
	require.False(t, exists, "a flushed blob is no longer in flight")

	require.Len(t, flushed, 1)
	require.True(t, flushed[0].Hot(), "a hot blob taints its packfile")
	var found bool
	for _, e := range flushed[0].Entries() {
		if e.MAC == mac {
			found = true
		}
	}
	require.True(t, found)
}

func TestSeqPackerRotatesPackfiles(t *testing.T) {
	ctx := newSeqContext(t)
	conf := storage.NewConfiguration()
	conf.Packfile.MaxSize = 1024

	var mu sync.Mutex
	var flushed []packfile.Packfile
	flusher := func(pf packfile.Packfile) error {
		mu.Lock()
		defer mu.Unlock()
		flushed = append(flushed, pf)
		return nil
	}

	mgr := packer.NewSeqPackerManager(ctx, conf, identityEncoder, newTestPackfileFactory(), sha256Factory, flusher)
	wait := runSeq(t, mgr)

	const n = 8
	for i := 0; i < n; i++ {
		require.NoError(t, mgr.Put(0, resources.RT_CHUNK, objects.MAC{byte(i), 0x03}, make([]byte, 600), false))
	}
	require.NoError(t, wait())
	require.NoError(t, ctx.Err())

	require.Greater(t, len(flushed), 1, "packfiles larger than MaxSize must be rotated")
	blobs := 0
	for _, pf := range flushed {
		for _, e := range pf.Entries() {
			if e.Type == resources.RT_CHUNK {
				blobs++
			}
		}
	}
	require.Equal(t, n, blobs)
}

func TestSeqPackerPackfileFactoryFailure(t *testing.T) {
	ctx := newSeqContext(t)
	factory := func(packfile.HashFactory) (packfile.Packfile, error) { return nil, errInjected }

	mgr := packer.NewSeqPackerManager(ctx, storage.NewConfiguration(), identityEncoder, factory, sha256Factory, func(packfile.Packfile) error { return nil })
	wait := runSeq(t, mgr)

	require.NoError(t, mgr.Put(0, resources.RT_CHUNK, objects.MAC{0x04}, []byte("data"), false))
	require.NoError(t, wait())
	require.ErrorIs(t, context.Cause(ctx), errInjected)
}

func TestSeqPackerAddBlobFailure(t *testing.T) {
	ctx := newSeqContext(t)
	factory := func(hf packfile.HashFactory) (packfile.Packfile, error) {
		pf, err := packfile.NewPackfileInMemory(hf)
		if err != nil {
			return nil, err
		}
		return &failingPackfile{Packfile: pf}, nil
	}

	mgr := packer.NewSeqPackerManager(ctx, storage.NewConfiguration(), identityEncoder, factory, sha256Factory, func(packfile.Packfile) error { return nil })
	wait := runSeq(t, mgr)

	require.NoError(t, mgr.Put(0, resources.RT_CHUNK, objects.MAC{0x05}, []byte("data"), false))
	require.NoError(t, wait())
	require.ErrorIs(t, context.Cause(ctx), errInjected)
}

func TestSeqPackerPutEncoderFailure(t *testing.T) {
	ctx := newSeqContext(t)
	encoder := func(io.Reader) (io.Reader, error) { return nil, errInjected }

	mgr := packer.NewSeqPackerManager(ctx, storage.NewConfiguration(), encoder, newTestPackfileFactory(), sha256Factory, func(packfile.Packfile) error { return nil })
	wait := runSeq(t, mgr)

	require.ErrorIs(t, mgr.Put(0, resources.RT_CHUNK, objects.MAC{0x06}, []byte("data"), false), errInjected)
	require.NoError(t, wait())
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errInjected }

func TestSeqPackerPutEncodedReadFailure(t *testing.T) {
	ctx := newSeqContext(t)
	encoder := func(io.Reader) (io.Reader, error) { return errReader{}, nil }

	mgr := packer.NewSeqPackerManager(ctx, storage.NewConfiguration(), encoder, newTestPackfileFactory(), sha256Factory, func(packfile.Packfile) error { return nil })
	wait := runSeq(t, mgr)

	require.ErrorIs(t, mgr.Put(0, resources.RT_CHUNK, objects.MAC{0x07}, []byte("data"), false), errInjected)
	require.NoError(t, wait())
}
