package repository_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/stretchr/testify/require"
)

func storeHasLock(t *testing.T, repo *repository.Repository, lockID objects.MAC) bool {
	t.Helper()
	locks, err := repo.GetLocks(context.Background())
	require.NoError(t, err)
	for _, id := range locks {
		if id == lockID {
			return true
		}
	}
	return false
}

func TestLockPutLockFails(t *testing.T) {
	repo, store := newHookRepository(t)
	store.put = func(res storage.StorageResource, mac objects.MAC, rd io.Reader) (int64, error, bool) {
		return 0, errInjected, res == storage.StorageResourceLock
	}

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	require.ErrorIs(t, err, errInjected)
	require.Nil(t, lock)
	require.False(t, storeHasLock(t, repo, lockID))
}

func TestLockListLocksFails(t *testing.T) {
	repo, store := newHookRepository(t)
	store.list = func(res storage.StorageResource) error {
		if res == storage.StorageResourceLock {
			return errInjected
		}
		return nil
	}

	lockID := objects.RandomMAC()
	lock, err := repo.LockExclusive(lockID)
	require.ErrorIs(t, err, errInjected)
	require.Nil(t, lock)

	// The lock we installed must have been removed.
	store.list = nil
	require.False(t, storeHasLock(t, repo, lockID))
}

func TestLockOtherLockUnreadable(t *testing.T) {
	repo, store := newHookRepository(t)
	otherID := plantLock(t, repo, false, false)
	store.get = func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool) {
		return nil, errInjected, res == storage.StorageResourceLock && mac == otherID
	}

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	require.ErrorIs(t, err, errInjected)
	require.Nil(t, lock)
	require.False(t, storeHasLock(t, repo, lockID))
	require.True(t, storeHasLock(t, repo, otherID))
}

// A lock that vanishes between listing and reading was released by its owner
// meanwhile: that is not a conflict.
func TestLockOtherLockVanishes(t *testing.T) {
	repo, store := newHookRepository(t)
	otherID := plantLock(t, repo, true, false)
	store.get = func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool) {
		if res != storage.StorageResourceLock || mac != otherID {
			return nil, nil, false
		}
		require.NoError(t, store.Store.Delete(context.Background(), storage.StorageResourceLock, 0, otherID))
		return nil, errInjected, true
	}

	lockID := objects.RandomMAC()
	lock, err := repo.LockExclusive(lockID)
	require.NoError(t, err)
	require.True(t, storeHasLock(t, repo, lockID))
	require.NoError(t, lock.Unlock())
	require.False(t, storeHasLock(t, repo, lockID))
}

func TestLockOtherLockCorrupt(t *testing.T) {
	repo, _ := newHookRepository(t)

	// Valid envelope, but the payload is not a lock.
	otherID := objects.RandomMAC()
	_, err := repo.PutLock(context.Background(), otherID, bytes.NewReader([]byte{0xc1, 0xc1}))
	require.NoError(t, err)

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	require.Error(t, err)
	require.Nil(t, lock)
	require.False(t, storeHasLock(t, repo, lockID))
	require.True(t, storeHasLock(t, repo, otherID))
}

func TestLockStaleLockRemovalFails(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		name := "shared"
		if exclusive {
			name = "exclusive"
		}
		t.Run(name, func(t *testing.T) {
			repo, store := newHookRepository(t)
			staleID := plantLock(t, repo, true, true)
			store.del = func(res storage.StorageResource, mac objects.MAC) (error, bool) {
				return errInjected, res == storage.StorageResourceLock && mac == staleID
			}

			lockID := objects.RandomMAC()
			var lock *repository.LockedRepository
			var err error
			if exclusive {
				lock, err = repo.LockExclusive(lockID)
			} else {
				lock, err = repo.LockShared(lockID)
			}

			if exclusive {
				// An exclusive lock cannot be granted while a lock, even a
				// stale one, may still be in place.
				require.ErrorIs(t, err, errInjected)
				require.Nil(t, lock)
				require.False(t, storeHasLock(t, repo, lockID))
			} else {
				// Shared locks tolerate a stale lock they could not remove.
				require.NoError(t, err)
				require.True(t, storeHasLock(t, repo, lockID))
				require.NoError(t, lock.Unlock())
			}
			require.True(t, storeHasLock(t, repo, staleID))
		})
	}
}

func TestLockConflictReleaseFails(t *testing.T) {
	repo, store := newHookRepository(t)
	plantLock(t, repo, true, false)

	lockID := objects.RandomMAC()
	store.del = func(res storage.StorageResource, mac objects.MAC) (error, bool) {
		return errInjected, res == storage.StorageResourceLock && mac == lockID
	}

	lock, err := repo.LockShared(lockID)
	require.Error(t, err)
	require.Nil(t, lock)
}

func TestLockCheckCorruptLock(t *testing.T) {
	repo, _ := newHookRepository(t)

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	require.NoError(t, err)
	t.Cleanup(func() { lock.Unlock() })

	require.NoError(t, lock.Check(context.Background()))

	// Overwrite our lock with something that is not a lock.
	_, err = repo.PutLock(context.Background(), lockID, bytes.NewReader([]byte{0xc1}))
	require.NoError(t, err)

	require.ErrorContains(t, lock.Check(context.Background()), "failed to read the repository lock")
}
