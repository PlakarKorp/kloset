package repository_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/stretchr/testify/require"
)

const unreadableLockHint = "delete this lock object from the store"

// requireLockError checks that err blames the lock otherID, and that it tells
// the operator to delete it only when the lock is unreadable.
func requireLockError(t *testing.T, err error, otherID objects.MAC, unreadable bool) {
	t.Helper()
	var lockErr *repository.LockError
	require.True(t, errors.As(err, &lockErr), "got %v", err)
	require.Equal(t, otherID, lockErr.Id)
	require.Contains(t, err.Error(), fmt.Sprintf("%x", otherID))
	require.Equal(t, unreadable, errors.Is(err, repository.ErrLockUnreadable))
	if unreadable {
		require.Contains(t, err.Error(), unreadableLockHint)
	} else {
		require.NotContains(t, err.Error(), unreadableLockHint)
	}
}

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
	requireLockError(t, err, otherID, false)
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
	requireLockError(t, err, otherID, true)
	require.Nil(t, lock)
	require.False(t, storeHasLock(t, repo, lockID))
	require.True(t, storeHasLock(t, repo, otherID))
}

// Junk written straight to a lock slot, as any client of a tokenless server
// can do, blocks both kinds of lock and names the object to remove.
func TestLockOtherLockJunk(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		t.Run(fmt.Sprintf("exclusive=%v", exclusive), func(t *testing.T) {
			repo, store := newHookRepository(t)

			otherID := objects.RandomMAC()
			_, err := store.Store.Put(context.Background(), storage.StorageResourceLock, 0, otherID,
				bytes.NewReader([]byte("nineteen junk bytes")))
			require.NoError(t, err)

			lockID := objects.RandomMAC()
			var lock *repository.LockedRepository
			if exclusive {
				lock, err = repo.LockExclusive(lockID)
			} else {
				lock, err = repo.LockShared(lockID)
			}
			requireLockError(t, err, otherID, true)
			require.Nil(t, lock)
			require.False(t, storeHasLock(t, repo, lockID))
			require.True(t, storeHasLock(t, repo, otherID))
		})
	}
}

// A lock cut short after its envelope header is unreadable.
func TestLockOtherLockTruncated(t *testing.T) {
	repo, store := newHookRepository(t)
	otherID := plantLock(t, repo, true, false)

	rd, err := store.Store.Get(context.Background(), storage.StorageResourceLock, 0, otherID, nil)
	require.NoError(t, err)
	raw, err := io.ReadAll(rd)
	rd.Close()
	require.NoError(t, err)
	raw = raw[:storage.STORAGE_HEADER_SIZE+4]
	_, err = store.Store.Put(context.Background(), storage.StorageResourceLock, 0, otherID, bytes.NewReader(raw))
	require.NoError(t, err)

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	requireLockError(t, err, otherID, true)
	require.Nil(t, lock)
	require.True(t, storeHasLock(t, repo, otherID))
}

func TestLockOtherLockOversized(t *testing.T) {
	repo, _ := newHookRepository(t)

	buffer := &bytes.Buffer{}
	require.NoError(t, repository.NewSharedLock(strings.Repeat("x", 1<<20)).SerializeToStream(buffer))
	otherID := objects.RandomMAC()
	_, err := repo.PutLock(context.Background(), otherID, buffer)
	require.NoError(t, err)

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	requireLockError(t, err, otherID, true)
	require.Nil(t, lock)
	require.False(t, storeHasLock(t, repo, lockID))
	require.True(t, storeHasLock(t, repo, otherID))
}

// A lock from a newer release is not garbage: it blocks, without the hint.
func TestLockOtherLockNewerVersion(t *testing.T) {
	repo, store := newHookRepository(t)

	current := versioning.GetCurrentVersion(resources.RT_LOCK)
	newer := versioning.NewVersion(current.Major()+1, 0, 0)
	rd, err := storage.Serialize(repo.GetMACHasher(), resources.RT_LOCK, newer, bytes.NewReader([]byte("from the future")))
	require.NoError(t, err)

	otherID := objects.RandomMAC()
	_, err = store.Store.Put(context.Background(), storage.StorageResourceLock, 0, otherID, rd)
	require.NoError(t, err)

	lockID := objects.RandomMAC()
	lock, err := repo.LockShared(lockID)
	requireLockError(t, err, otherID, false)
	require.Nil(t, lock)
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
