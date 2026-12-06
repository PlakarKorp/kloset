package repository_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"testing"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/throttle"
	"github.com/stretchr/testify/require"
)

type spyCall struct {
	method string
	res    storage.StorageResource
	flag   integration.StorageFlag
	mac    objects.MAC
	rg     *storage.Range
	data   []byte
}

type trackingCloser struct {
	io.Reader
	closed bool
}

func (c *trackingCloser) Close() error {
	c.closed = true
	return nil
}

// spyStore records every call it receives and returns canned values, so the
// tests can check that ThrottledStore forwards each call unchanged.
type spyStore struct {
	calls []spyCall

	getData []byte
	getErr  error
	getRC   *trackingCloser

	// error returned by io.ReadAll on the reader handed to Put
	putReadErr error
}

func (s *spyStore) record(c spyCall) { s.calls = append(s.calls, c) }

func (s *spyStore) Create(ctx context.Context, data []byte) error {
	s.record(spyCall{method: "Create", data: data})
	return errors.New("create")
}

func (s *spyStore) Open(ctx context.Context) ([]byte, error) {
	s.record(spyCall{method: "Open"})
	return []byte("config"), errors.New("open")
}

func (s *spyStore) Ping(ctx context.Context) error {
	s.record(spyCall{method: "Ping"})
	return errors.New("ping")
}

func (s *spyStore) Origin() string        { s.record(spyCall{method: "Origin"}); return "origin" }
func (s *spyStore) Type() string          { s.record(spyCall{method: "Type"}); return "type" }
func (s *spyStore) Root() string          { s.record(spyCall{method: "Root"}); return "root" }
func (s *spyStore) Flags() location.Flags { s.record(spyCall{method: "Flags"}); return 42 }

func (s *spyStore) Mode(ctx context.Context) (storage.Mode, error) {
	s.record(spyCall{method: "Mode"})
	return storage.ModeRead, errors.New("mode")
}

func (s *spyStore) Size(ctx context.Context) (int64, error) {
	s.record(spyCall{method: "Size"})
	return 1234, errors.New("size")
}

func (s *spyStore) List(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag) iter.Seq2[*integration.StorageResourceEntry, error] {
	s.record(spyCall{method: "List", res: res, flag: flag})
	return func(yield func(*integration.StorageResourceEntry, error) bool) {
		yield(&integration.StorageResourceEntry{MAC: objects.MAC{0x11}}, nil)
	}
}

func (s *spyStore) Put(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag, mac objects.MAC, rd io.Reader) (int64, error) {
	data, err := io.ReadAll(rd)
	s.putReadErr = err
	s.record(spyCall{method: "Put", res: res, flag: flag, mac: mac, data: data})
	return int64(len(data)), err
}

func (s *spyStore) Get(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag, mac objects.MAC, rg *storage.Range) (io.ReadCloser, error) {
	s.record(spyCall{method: "Get", res: res, flag: flag, mac: mac, rg: rg})
	if s.getErr != nil {
		return nil, s.getErr
	}
	s.getRC = &trackingCloser{Reader: bytes.NewReader(s.getData)}
	return s.getRC, nil
}

func (s *spyStore) Delete(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag, mac objects.MAC) error {
	s.record(spyCall{method: "Delete", res: res, flag: flag, mac: mac})
	return errors.New("delete")
}

func (s *spyStore) Close(ctx context.Context) error {
	s.record(spyCall{method: "Close"})
	return errors.New("close")
}

func (s *spyStore) last(t *testing.T) spyCall {
	t.Helper()
	require.NotEmpty(t, s.calls)
	return s.calls[len(s.calls)-1]
}

func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestThrottledStoreForwardsCalls(t *testing.T) {
	spy := &spyStore{}
	ts := repository.NewThrottledStore(spy, throttle.NewThrottler(0, 0))
	ctx := context.Background()
	mac := objects.MAC{0xAA, 0xBB}

	require.EqualError(t, ts.Create(ctx, []byte("cfg")), "create")
	require.Equal(t, spyCall{method: "Create", data: []byte("cfg")}, spy.last(t))

	data, err := ts.Open(ctx)
	require.EqualError(t, err, "open")
	require.Equal(t, []byte("config"), data)

	require.EqualError(t, ts.Ping(ctx), "ping")
	require.Equal(t, "origin", ts.Origin())
	require.Equal(t, "type", ts.Type())
	require.Equal(t, "root", ts.Root())
	require.Equal(t, location.Flags(42), ts.Flags())

	mode, err := ts.Mode(ctx)
	require.EqualError(t, err, "mode")
	require.Equal(t, storage.ModeRead, mode)

	size, err := ts.Size(ctx)
	require.EqualError(t, err, "size")
	require.EqualValues(t, 1234, size)

	var listed []objects.MAC
	for e, err := range ts.List(ctx, storage.StorageResourceState, storage.StorageHot) {
		require.NoError(t, err)
		listed = append(listed, e.MAC)
	}
	require.Equal(t, []objects.MAC{{0x11}}, listed)
	require.Equal(t, spyCall{method: "List", res: storage.StorageResourceState, flag: storage.StorageHot}, spy.last(t))

	require.EqualError(t, ts.Delete(ctx, storage.StorageResourcePackfile, storage.StorageHot, mac), "delete")
	require.Equal(t, spyCall{method: "Delete", res: storage.StorageResourcePackfile, flag: storage.StorageHot, mac: mac}, spy.last(t))

	require.EqualError(t, ts.Close(ctx), "close")

	var methods []string
	for _, c := range spy.calls {
		methods = append(methods, c.method)
	}
	require.Equal(t, []string{"Create", "Open", "Ping", "Origin", "Type", "Root", "Flags", "Mode", "Size", "List", "Delete", "Close"}, methods)
}

func TestThrottledStorePutGetForwardArguments(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 1000)
	spy := &spyStore{getData: payload}
	ts := repository.NewThrottledStore(spy, throttle.NewThrottler(0, 0))
	ctx := context.Background()
	mac := objects.MAC{0x01}
	rg := &storage.Range{Offset: 3, Length: 7}

	for _, res := range []storage.StorageResource{storage.StorageResourcePackfile, storage.StorageResourceLock} {
		n, err := ts.Put(ctx, res, storage.StorageHot, mac, bytes.NewReader(payload))
		require.NoError(t, err)
		require.EqualValues(t, len(payload), n)
		require.Equal(t, spyCall{method: "Put", res: res, flag: storage.StorageHot, mac: mac, data: payload}, spy.last(t))

		rc, err := ts.Get(ctx, res, storage.StorageHot, mac, rg)
		require.NoError(t, err)
		require.Equal(t, spyCall{method: "Get", res: res, flag: storage.StorageHot, mac: mac, rg: rg}, spy.last(t))
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.Equal(t, payload, got)

		// Closing the returned reader must close the store's reader.
		require.False(t, spy.getRC.closed)
		require.NoError(t, rc.Close())
		require.True(t, spy.getRC.closed)
	}
}

func TestThrottledStoreGetError(t *testing.T) {
	spy := &spyStore{getErr: errors.New("boom")}
	ts := repository.NewThrottledStore(spy, throttle.NewThrottler(10, 10))

	for _, res := range []storage.StorageResource{storage.StorageResourceState, storage.StorageResourceLock} {
		rc, err := ts.Get(context.Background(), res, 0, objects.MAC{}, nil)
		require.EqualError(t, err, "boom")
		require.Nil(t, rc)
	}
}

// With a 10 B/s budget, moving 100 bytes owes ~9s of waiting; on a cancelled
// context the throttler must give up instead, which is how we observe that a
// stream went through the throttler without relying on wall-clock timing.
func TestThrottledStorePutChargesWriteBudget(t *testing.T) {
	payload := bytes.Repeat([]byte("w"), 100)

	t.Run("write limited", func(t *testing.T) {
		spy := &spyStore{}
		ts := repository.NewThrottledStore(spy, throttle.NewThrottler(0, 10))

		_, err := ts.Put(cancelledContext(), storage.StorageResourcePackfile, 0, objects.MAC{}, bytes.NewReader(payload))
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, spy.putReadErr, context.Canceled)
	})

	t.Run("read limit does not apply to Put", func(t *testing.T) {
		spy := &spyStore{}
		ts := repository.NewThrottledStore(spy, throttle.NewThrottler(10, 0))

		n, err := ts.Put(cancelledContext(), storage.StorageResourcePackfile, 0, objects.MAC{}, bytes.NewReader(payload))
		require.NoError(t, err)
		require.EqualValues(t, len(payload), n)
		require.Equal(t, payload, spy.last(t).data)
	})

	t.Run("locks are never throttled", func(t *testing.T) {
		spy := &spyStore{}
		ts := repository.NewThrottledStore(spy, throttle.NewThrottler(10, 10))

		n, err := ts.Put(cancelledContext(), storage.StorageResourceLock, 0, objects.MAC{}, bytes.NewReader(payload))
		require.NoError(t, err)
		require.EqualValues(t, len(payload), n)
		require.Equal(t, payload, spy.last(t).data)
	})
}

func TestThrottledStoreGetChargesReadBudget(t *testing.T) {
	payload := bytes.Repeat([]byte("r"), 100)

	t.Run("read limited", func(t *testing.T) {
		spy := &spyStore{getData: payload}
		ts := repository.NewThrottledStore(spy, throttle.NewThrottler(10, 0))

		rc, err := ts.Get(cancelledContext(), storage.StorageResourcePackfile, 0, objects.MAC{}, nil)
		require.NoError(t, err)
		_, err = io.ReadAll(rc)
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, rc.Close())
		require.True(t, spy.getRC.closed)
	})

	t.Run("write limit does not apply to Get", func(t *testing.T) {
		spy := &spyStore{getData: payload}
		ts := repository.NewThrottledStore(spy, throttle.NewThrottler(0, 10))

		rc, err := ts.Get(cancelledContext(), storage.StorageResourcePackfile, 0, objects.MAC{}, nil)
		require.NoError(t, err)
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.Equal(t, payload, got)
	})

	t.Run("locks are never throttled", func(t *testing.T) {
		spy := &spyStore{getData: payload}
		ts := repository.NewThrottledStore(spy, throttle.NewThrottler(10, 10))

		rc, err := ts.Get(cancelledContext(), storage.StorageResourceLock, 0, objects.MAC{}, nil)
		require.NoError(t, err)
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.Equal(t, payload, got)
	})
}

// Throttling is shared: two streams draw from the same write budget.
func TestThrottledStoreSharesBudgetAcrossCalls(t *testing.T) {
	spy := &spyStore{}
	ts := repository.NewThrottledStore(spy, throttle.NewThrottler(0, 100))

	// The first 100 bytes fit in the initial burst.
	_, err := ts.Put(cancelledContext(), storage.StorageResourceState, 0, objects.MAC{}, bytes.NewReader(make([]byte, 100)))
	require.NoError(t, err)

	// The budget is now spent: even a small second write has to wait.
	_, err = ts.Put(cancelledContext(), storage.StorageResourceState, 0, objects.MAC{}, bytes.NewReader(make([]byte, 100)))
	require.ErrorIs(t, err, context.Canceled)
}
