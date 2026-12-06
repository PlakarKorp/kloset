package repository_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/hashing"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/repository/packer"
	"github.com/PlakarKorp/kloset/resources"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/stretchr/testify/require"
)

var errInjected = errors.New("injected failure")

// --- IngestStateFile -------------------------------------------------------

func TestIngestStateFileInvalidState(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	// A well-formed state envelope around content that is not a state.
	mac := objects.MAC{0x42}
	require.NoError(t, repo.PutState(mac, bytes.NewReader([]byte("definitely not a state"))))
	statePath := findStateFile(t, repo, mac)
	require.NotEmpty(t, statePath)

	require.Error(t, repo.IngestStateFile(mac))
}

// --- CheckReadable ---------------------------------------------------------

func TestCheckReadable(t *testing.T) {
	repo, store := newHookRepository(t)

	require.NoError(t, repo.CheckReadable())

	store.mode = func(context.Context) (storage.Mode, error) { return storage.ModeRead, nil }
	require.NoError(t, repo.CheckReadable())

	store.mode = func(context.Context) (storage.Mode, error) { return storage.ModeWrite, nil }
	require.ErrorIs(t, repo.CheckReadable(), repository.ErrNotReadable)

	store.mode = func(context.Context) (storage.Mode, error) { return 0, nil }
	require.ErrorIs(t, repo.CheckReadable(), repository.ErrNotReadable)

	store.mode = func(context.Context) (storage.Mode, error) { return storage.ModeRead, errInjected }
	require.ErrorIs(t, repo.CheckReadable(), errInjected)
}

// --- GetState --------------------------------------------------------------

func TestGetStateStoreError(t *testing.T) {
	repo, store := newHookRepository(t)
	store.get = func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool) {
		return nil, errInjected, res == storage.StorageResourceState
	}

	rd, _, err := repo.GetState(objects.MAC{0x01})
	require.ErrorIs(t, err, errInjected)
	require.Nil(t, rd)
}

func TestGetStateNewerVersion(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	mac := objects.MAC{0x07}
	rd, err := storage.Serialize(repo.GetMACHasher(), resources.RT_STATE, versioning.FromString("99.0.0"), bytes.NewReader([]byte("future")))
	require.NoError(t, err)
	_, err = repo.Store().Put(repo.AppContext(), storage.StorageResourceState, 0, mac, rd)
	require.NoError(t, err)

	_, _, err = repo.GetState(mac)
	require.ErrorContains(t, err, "is newer than current version")
}

func TestGetStateUndecryptable(t *testing.T) {
	passphrase := []byte("passphrase")
	repo := ptesting.GenerateRepository(t, nil, nil, &passphrase)

	// Correct envelope (and MAC), but the payload is not encrypted.
	mac := objects.MAC{0x08}
	rd, err := storage.Serialize(repo.GetMACHasher(), resources.RT_STATE, versioning.GetCurrentVersion(resources.RT_STATE), bytes.NewReader([]byte("plaintext")))
	require.NoError(t, err)
	_, err = repo.Store().Put(repo.AppContext(), storage.StorageResourceState, 0, mac, rd)
	require.NoError(t, err)

	_, _, err = repo.GetState(mac)
	require.Error(t, err)
}

// --- NewRepository ---------------------------------------------------------

func wrapConfig(t *testing.T, version versioning.Version, payload []byte) []byte {
	t.Helper()
	hasher := hashing.GetHasher(hashing.DEFAULT_HASHING_ALGORITHM)
	rd, err := storage.Serialize(hasher, resources.RT_CONFIG, version, bytes.NewReader(payload))
	require.NoError(t, err)
	wrapped, err := io.ReadAll(rd)
	require.NoError(t, err)
	return wrapped
}

func TestNewRepositoryNilOpts(t *testing.T) {
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	config, err := base.Store().Open(base.AppContext())
	require.NoError(t, err)

	repo, err := repository.NewRepository(newContext(t, t.TempDir()), nil, base.Store(), config, nil)
	require.NoError(t, err)
	t.Cleanup(func() { repo.Close() })

	require.Equal(t, base.Configuration().RepositoryID, repo.Configuration().RepositoryID)
	// No throttling requested: the store is used as is.
	require.Same(t, base.Store(), repo.Store())
}

func TestNewRepositoryThrottled(t *testing.T) {
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	config, err := base.Store().Open(base.AppContext())
	require.NoError(t, err)

	for _, opts := range []*repository.RepositoryOpts{
		{MaxReadRate: 1 << 20},
		{MaxWriteRate: 1 << 20},
	} {
		repo, err := repository.NewRepository(newContext(t, t.TempDir()), nil, base.Store(), config, opts)
		require.NoError(t, err)
		require.IsType(t, &repository.ThrottledStore{}, repo.Store())

		// The throttled repository is fully functional.
		require.NoError(t, repo.PutState(objects.MAC{0x01}, bytes.NewReader([]byte("hello"))))
		rd, _, err := repo.GetState(objects.MAC{0x01})
		require.NoError(t, err)
		got, err := io.ReadAll(rd)
		rd.Close()
		require.NoError(t, err)
		require.Equal(t, []byte("hello"), got)
		require.NoError(t, repo.Close())
	}
}

func TestNewRepositoryInvalidConfigPayload(t *testing.T) {
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	config := wrapConfig(t, versioning.GetCurrentVersion(resources.RT_CONFIG), []byte{0xc1, 0xc1, 0xc1})

	_, err := repository.NewRepository(base.AppContext(), nil, base.Store(), config, nil)
	require.Error(t, err)
}

func TestNewRepositoryNewerConfigVersion(t *testing.T) {
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	cfg := base.Configuration()
	serialized, err := cfg.ToBytes()
	require.NoError(t, err)
	config := wrapConfig(t, versioning.FromString("99.0.0"), serialized)

	_, err = repository.NewRepository(base.AppContext(), nil, base.Store(), config, nil)
	require.ErrorContains(t, err, "is newer than current version")
}

func TestNewRepositoryUnusableCacheDir(t *testing.T) {
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	config, err := base.Store().Open(base.AppContext())
	require.NoError(t, err)

	// The cache directory is a regular file: the state cache cannot be
	// created below it.
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, []byte("x"), 0o644))
	ctx := newContext(t, t.TempDir())
	ctx.CacheDir = notADir

	_, err = repository.NewRepository(ctx, nil, base.Store(), config, &repository.RepositoryOpts{RWStateCache: true})
	require.Error(t, err)
}

func TestNewRepositoryRebuildError(t *testing.T) {
	base := ptesting.GenerateRepository(t, nil, nil, nil)
	store := &hookStore{
		Store: base.Store(),
		list: func(res storage.StorageResource) error {
			if res == storage.StorageResourceState {
				return errInjected
			}
			return nil
		},
	}
	config, err := store.Open(base.AppContext())
	require.NoError(t, err)

	_, err = repository.NewRepository(newContext(t, t.TempDir()), nil, store, config, &repository.RepositoryOpts{DoRebuild: true, RWStateCache: true})
	require.ErrorIs(t, err, errInjected)
}

// --- PutPtarPackfile -------------------------------------------------------

func newPtarWriter(t *testing.T, repo *repository.Repository) (*repository.RepositoryWriter, *caching.PackingCache, objects.MAC) {
	t.Helper()
	cacheManager := caching.NewManager(pebble.Constructor(t.TempDir()))
	t.Cleanup(func() { cacheManager.Close() })

	stateID := objects.RandomMAC()
	scanCache, err := cacheManager.Scan(stateID)
	require.NoError(t, err)
	t.Cleanup(func() { scanCache.Close() })

	packingCache, err := cacheManager.Packing()
	require.NoError(t, err)
	t.Cleanup(func() { packingCache.Close() })

	writer := repo.NewRepositoryWriter(scanCache, stateID, repository.DefaultType, "")
	return writer, packingCache, stateID
}

// identity is the blob encoder for a repository without compression nor
// encryption, which is what GenerateRepository builds.
func identity(r io.Reader) (io.Reader, error) { return r, nil }

func TestPutPtarPackfileBlobsRetrievable(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	writer, packingCache, stateID := newPtarWriter(t, repo)

	pw := packer.NewPackWriter(writer.PutPtarPackfile, identity, writer.GetMACHasher, packingCache)

	blobs := map[objects.MAC][]byte{}
	for _, content := range []string{"first blob", "second, longer, blob", "third"} {
		data := []byte(content)
		mac := repo.ComputeMAC(data)
		blobs[mac] = data
		require.NoError(t, pw.WriteBlob(resources.RT_CHUNK, versioning.GetCurrentVersion(resources.RT_CHUNK), mac, data, 0))
	}
	require.NoError(t, pw.Finalize())

	packfiles, err := repo.GetPackfiles()
	require.NoError(t, err)
	require.Len(t, packfiles, 1)

	for mac := range blobs {
		require.True(t, writer.BlobExists(resources.RT_CHUNK, mac))
	}

	require.NoError(t, writer.CommitTransaction(stateID))
	require.NoError(t, repo.RebuildState())

	for mac, data := range blobs {
		rd, err := repo.GetBlob(resources.RT_CHUNK, mac)
		require.NoError(t, err)
		got, err := io.ReadAll(rd)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}

func TestPutPtarPackfileStoreError(t *testing.T) {
	repo, store := newHookRepository(t)
	store.put = func(res storage.StorageResource, mac objects.MAC, rd io.Reader) (int64, error, bool) {
		return 0, errInjected, res == storage.StorageResourcePackfile
	}
	writer, packingCache, _ := newPtarWriter(t, repo)

	pw := packer.NewPackWriter(writer.PutPtarPackfile, identity, writer.GetMACHasher, packingCache)

	data := []byte("never stored")
	mac := repo.ComputeMAC(data)
	err := pw.WriteBlob(resources.RT_CHUNK, versioning.GetCurrentVersion(resources.RT_CHUNK), mac, data, 0)
	require.ErrorIs(t, err, errInjected)
	pw.Abort()

	// Nothing may be recorded for a packfile that was not stored.
	require.False(t, writer.BlobExists(resources.RT_CHUNK, mac))
}

func TestPutPtarPackfileDirect(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	writer, packingCache, _ := newPtarWriter(t, repo)

	// Index entries in the packing cache are what PutPtarPackfile turns into
	// deltas.
	mac := objects.MAC{0x10}
	blob := packer.Blob{Type: resources.RT_CHUNK, Version: versioning.GetCurrentVersion(resources.RT_CHUNK), MAC: mac, Offset: 0, Length: 4}
	serialized, err := blob.Serialize()
	require.NoError(t, err)
	require.NoError(t, packingCache.PutIndexBlob(resources.RT_CHUNK, mac, serialized))

	pw := &packer.PackWriter{Index: packingCache, Reader: bytes.NewReader([]byte("data"))}
	require.NoError(t, writer.PutPtarPackfile(pw))
	require.True(t, writer.BlobExists(resources.RT_CHUNK, mac))

	// A corrupt index entry is reported.
	require.NoError(t, packingCache.PutIndexBlob(resources.RT_CHUNK, objects.MAC{0x11}, []byte{0xc1}))
	pw = &packer.PackWriter{Index: packingCache, Reader: bytes.NewReader([]byte("data"))}
	require.Error(t, writer.PutPtarPackfile(pw))
}

// --- RebuildState ----------------------------------------------------------

func TestRebuildStateInvalidRemoteState(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	require.NoError(t, repo.PutState(objects.MAC{0x01}, bytes.NewReader([]byte("not a state"))))
	require.Error(t, repo.RebuildState())
}

func TestRebuildStateGetStateError(t *testing.T) {
	repo, store := newHookRepository(t)
	require.NoError(t, repo.PutState(objects.MAC{0x01}, bytes.NewReader([]byte("x"))))
	store.get = func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool) {
		return nil, errInjected, res == storage.StorageResourceState
	}
	require.ErrorIs(t, repo.RebuildState(), errInjected)
}
