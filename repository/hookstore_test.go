package repository_test

import (
	"context"
	"io"
	"iter"
	"os"
	"testing"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// hookStore wraps a real store and lets a test override individual calls to
// inject failures. A nil hook forwards to the wrapped store.
type hookStore struct {
	storage.Store

	mode func(ctx context.Context) (storage.Mode, error)
	list func(res storage.StorageResource) error
	get  func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool)
	put  func(res storage.StorageResource, mac objects.MAC, rd io.Reader) (int64, error, bool)
	del  func(res storage.StorageResource, mac objects.MAC) (error, bool)
}

func (s *hookStore) Mode(ctx context.Context) (storage.Mode, error) {
	if s.mode != nil {
		return s.mode(ctx)
	}
	return s.Store.Mode(ctx)
}

func (s *hookStore) List(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag) iter.Seq2[*integration.StorageResourceEntry, error] {
	if s.list != nil {
		if err := s.list(res); err != nil {
			return func(yield func(*integration.StorageResourceEntry, error) bool) {
				yield(nil, err)
			}
		}
	}
	return s.Store.List(ctx, res, flag)
}

func (s *hookStore) Get(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag, mac objects.MAC, rg *storage.Range) (io.ReadCloser, error) {
	if s.get != nil {
		if rc, err, handled := s.get(res, mac); handled {
			return rc, err
		}
	}
	return s.Store.Get(ctx, res, flag, mac, rg)
}

func (s *hookStore) Put(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag, mac objects.MAC, rd io.Reader) (int64, error) {
	if s.put != nil {
		if n, err, handled := s.put(res, mac, rd); handled {
			return n, err
		}
	}
	return s.Store.Put(ctx, res, flag, mac, rd)
}

func (s *hookStore) Delete(ctx context.Context, res storage.StorageResource, flag integration.StorageFlag, mac objects.MAC) error {
	if s.del != nil {
		if err, handled := s.del(res, mac); handled {
			return err
		}
	}
	return s.Store.Delete(ctx, res, flag, mac)
}

// newHookRepository opens a second repository over base's store wrapped in a
// hookStore, sharing base's context and caches. Hooks may be set on the
// returned store after the repository is opened.
func newHookRepository(t *testing.T) (*repository.Repository, *hookStore) {
	t.Helper()
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	store := &hookStore{Store: base.Store()}

	config, err := store.Open(base.AppContext())
	require.NoError(t, err)

	repo, err := repository.NewRepository(base.AppContext(), nil, store, config, &repository.RepositoryOpts{RWStateCache: true})
	require.NoError(t, err)
	t.Cleanup(func() { repo.Close() })

	return repo, store
}

// newContext returns a fresh application context with its own, empty cache
// directory.
func newContext(t *testing.T, cacheDir string) *kcontext.KContext {
	t.Helper()
	ctx := kcontext.NewKContext()
	ctx.Client = "plakar-test/1.0.0"
	ctx.MaxConcurrency = 1
	ctx.CacheDir = cacheDir
	ctx.SetLogger(logging.NewLogger(os.Stdout, os.Stderr))
	cache := caching.NewManager(pebble.Constructor(cacheDir))
	ctx.SetCache(cache)
	t.Cleanup(func() { cache.Close() })
	return ctx
}
