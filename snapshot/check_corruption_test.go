package snapshot_test

import (
	"os"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// covOnePackfilePerBlob makes a repository where every blob lands in its own
// packfile, so deleting one packfile loses exactly one blob.
func covOnePackfilePerBlob(t *testing.T) *repository.Repository {
	t.Helper()
	return ptesting.GenerateRepositoryWithConfig(t, nil, nil, nil, func(c *storage.Configuration) {
		c.Packfile.MaxSize = 1
	})
}

// covWriteSnapshot backs up what fill queues and commits it, then loads
// it back with a check cache attached.
func covWriteSnapshot(t *testing.T, repo *repository.Repository, fill func(*snapshot.Builder, *covWriter)) *snapshot.Snapshot {
	t.Helper()

	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "cov"})
	require.NoError(t, err)

	w, err := covNewWriter(builder, "mem://cov", "mem", "/")
	require.NoError(t, err)
	fill(builder, w)
	require.NoError(t, w.Close())
	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, repo.RebuildState())

	return covLoad(t, repo, builder.Header.Identifier)
}

// covLoad loads a snapshot with a fresh check cache view.
func covLoad(t *testing.T, repo *repository.Repository, id objects.MAC) *snapshot.Snapshot {
	t.Helper()
	snap, err := snapshot.Load(repo, id)
	require.NoError(t, err)
	checkCache, err := repo.AppContext().GetCache().Check()
	require.NoError(t, err)
	snap.SetCheckCache(checkCache)
	t.Cleanup(func() { snap.Close() })
	return snap
}

func covWriteFile(t *testing.T, w *covWriter, name, content string) {
	t.Helper()
	require.NoError(t, w.WriteFile(name, objects.FileInfo{Lmode: 0644, Lsize: -1}, strings.NewReader(content)))
}

func covEntry(t *testing.T, snap *snapshot.Snapshot, name string) (objects.MAC, *objects.Object) {
	t.Helper()
	fs, err := snap.Filesystem()
	require.NoError(t, err)
	e, err := fs.GetEntry(name)
	require.NoError(t, err)
	obj, err := snap.LookupObject(e.Object)
	require.NoError(t, err)
	return e.Object, obj
}

// A chunk whose stored bytes no longer match its MAC must fail a full check:
// that is the whole point of recomputing the MACs.
func TestCheckDetectsTamperedChunk(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	const content = "the genuine content of the file"

	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		// plant garbage under the MAC the chunk will have: the backup
		// then finds it present and does not store the real bytes.
		rw := snapshot.CovRepositoryWriter(b)
		require.NoError(t, rw.PutBlob(resources.RT_CHUNK, rw.ComputeMAC([]byte(content)), []byte("tampered bytes"), false))

		covWriteFile(t, w, "/tampered.txt", content)
		covWriteFile(t, w, "/fine.txt", "untouched")
	})

	err := snap.Check("/", &snapshot.CheckOptions{})
	require.Error(t, err)

	// the check outcome is cached, a second run must still fail
	require.Error(t, snap.Check("/", &snapshot.CheckOptions{}))

	// checking only the sound file is fine
	require.NoError(t, covLoad(t, repo, snap.Header.Identifier).Check("/fine.txt", &snapshot.CheckOptions{}))
}

// A chunk that cannot be fetched anymore fails the check of its file.
func TestCheckDetectsMissingChunk(t *testing.T) {
	t.Parallel()
	repo := covOnePackfilePerBlob(t)
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		covWriteFile(t, w, "/victim.txt", "content whose chunk will vanish")
		covWriteFile(t, w, "/fine.txt", "untouched")
	})

	_, obj := covEntry(t, snap, "/victim.txt")
	require.Len(t, obj.Chunks, 1)
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_CHUNK, obj.Chunks[0].ContentMAC)))

	snap = covLoad(t, repo, snap.Header.Identifier)
	require.Error(t, snap.Check("/", &snapshot.CheckOptions{}))
	require.Error(t, snap.Check("/victim.txt", &snapshot.CheckOptions{}))
}

// An object that cannot be fetched anymore fails the check of its file.
func TestCheckDetectsMissingObject(t *testing.T) {
	t.Parallel()
	repo := covOnePackfilePerBlob(t)
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		covWriteFile(t, w, "/victim.txt", "content whose object will vanish")
	})

	objMAC, _ := covEntry(t, snap, "/victim.txt")
	require.NoError(t, repo.DeletePackfile(packfileOf(t, repo, resources.RT_OBJECT, objMAC)))

	snap = covLoad(t, repo, snap.Header.Identifier)
	require.Error(t, snap.Check("/", &snapshot.CheckOptions{}))
}

// checkObject must tell apart a missing object, an object with a missing
// chunk, and an object whose chunks are sound but do not add up to its MAC.
func TestCheckObjectCorruptionKinds(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	var (
		badSum, missingChunk, missingChunkFast, sound objects.MAC
		absent, absentFast                            = objects.RandomMAC(), objects.RandomMAC()
	)

	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		rw := snapshot.CovRepositoryWriter(b)

		putObject := func(obj *objects.Object) objects.MAC {
			data, err := obj.Serialize()
			require.NoError(t, err)
			mac := rw.ComputeMAC(data)
			require.NoError(t, rw.PutBlob(resources.RT_OBJECT, mac, data, true))
			return mac
		}
		chunkOf := func(data []byte) objects.Chunk {
			mac := rw.ComputeMAC(data)
			require.NoError(t, rw.PutBlob(resources.RT_CHUNK, mac, data, false))
			c := objects.NewChunk()
			c.ContentMAC = mac
			c.Length = uint32(len(data))
			return *c
		}

		good := chunkOf([]byte("a sound chunk"))

		obj := objects.NewObject()
		obj.Chunks = []objects.Chunk{good}
		obj.ContentMAC = rw.ComputeMAC([]byte("a sound chunk"))
		sound = putObject(obj)

		obj = objects.NewObject()
		obj.Chunks = []objects.Chunk{good}
		obj.ContentMAC = objects.RandomMAC() // does not match the chunks
		badSum = putObject(obj)

		lost := objects.NewChunk()
		lost.ContentMAC = objects.RandomMAC()
		obj = objects.NewObject()
		obj.Chunks = []objects.Chunk{good, *lost}
		obj.ContentMAC = objects.RandomMAC()
		missingChunk = putObject(obj)

		lost2 := objects.NewChunk()
		lost2.ContentMAC = objects.RandomMAC()
		obj = objects.NewObject()
		obj.Chunks = []objects.Chunk{*lost2}
		obj.ContentMAC = objects.RandomMAC()
		missingChunkFast = putObject(obj)

		covWriteFile(t, w, "/placeholder", "x")
	})

	require.NoError(t, snapshot.CovCheckObject(snap, sound, false))
	// cached: still fine
	require.NoError(t, snapshot.CovCheckObject(snap, sound, false))

	require.ErrorIs(t, snapshot.CovCheckObject(snap, badSum, false), snapshot.ErrObjectCorrupted)

	require.ErrorIs(t, snapshot.CovCheckObject(snap, missingChunk, false), snapshot.ErrObjectCorrupted)
	require.ErrorIs(t, snapshot.CovCheckObject(snap, missingChunkFast, true), snapshot.ErrObjectCorrupted)

	require.ErrorIs(t, snapshot.CovCheckObject(snap, absent, false), snapshot.ErrObjectMissing)
	require.ErrorIs(t, snapshot.CovCheckObject(snap, absentFast, true), snapshot.ErrObjectMissing)

	// a cached failure is reported again, not turned into a success
	err := snapshot.CovCheckObject(snap, absent, false)
	require.Error(t, err)
	require.Equal(t, snapshot.ErrObjectMissing.Error(), err.Error())
	err = snapshot.CovCheckObject(snap, badSum, false)
	require.Error(t, err)
	require.Equal(t, snapshot.ErrObjectCorrupted.Error(), err.Error())
}

// A tree with every kind of entry checks fine, also when rerun from the
// cached statuses.
func TestCheckAllEntryKinds(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		require.NoError(t, w.Mkdir("/dir", objects.FileInfo{Lmode: 0755}))
		covWriteFile(t, w, "/dir/file", "file content")
		covWriteFile(t, w, "/dir/same", "file content") // shares the object
		require.NoError(t, w.Symlink("file", "/dir/link", objects.FileInfo{Lmode: 0777}))
		require.NoError(t, w.WriteFile("/dir/fifo", objects.FileInfo{Lmode: os.ModeNamedPipe | 0600}, strings.NewReader("")))
	})

	for _, fast := range []bool{false, true} {
		require.NoError(t, snap.Check("/", &snapshot.CheckOptions{FastCheck: fast}))
		require.NoError(t, snap.Check("/dir", &snapshot.CheckOptions{FastCheck: fast}))
	}
	// a fresh view only finds cached entry statuses
	require.NoError(t, covLoad(t, repo, snap.Header.Identifier).Check("/dir", &snapshot.CheckOptions{}))
}

// Checking several snapshots with one check cache, as a multi-snapshot check
// does, skips the entries already verified but still reports the ones found
// broken.
func TestCheckSharedCacheAcrossSnapshots(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	const content = "the genuine content of the file"

	first := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		rw := snapshot.CovRepositoryWriter(b)
		require.NoError(t, rw.PutBlob(resources.RT_CHUNK, rw.ComputeMAC([]byte(content)), []byte("tampered bytes"), false))
		require.NoError(t, w.Mkdir("/dir", objects.FileInfo{Lmode: 0755}))
		covWriteFile(t, w, "/dir/tampered.txt", content)
		covWriteFile(t, w, "/dir/fine.txt", "untouched")
		require.NoError(t, w.Symlink("fine.txt", "/dir/link", objects.FileInfo{Lmode: 0777}))
	})
	second := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		require.NoError(t, w.Mkdir("/dir", objects.FileInfo{Lmode: 0755}))
		covWriteFile(t, w, "/dir/tampered.txt", content)
		covWriteFile(t, w, "/dir/fine.txt", "untouched")
		require.NoError(t, w.Symlink("fine.txt", "/dir/link", objects.FileInfo{Lmode: 0777}))
		covWriteFile(t, w, "/new.txt", "only in the second snapshot")
	})
	third := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		require.NoError(t, w.Mkdir("/dir", objects.FileInfo{Lmode: 0755}))
		covWriteFile(t, w, "/dir/fine.txt", "untouched")
		require.NoError(t, w.Symlink("fine.txt", "/dir/link", objects.FileInfo{Lmode: 0777}))
		covWriteFile(t, w, "/other.txt", "only in the third snapshot")
	})

	shared, err := repo.AppContext().GetCache().Check()
	require.NoError(t, err)
	for _, s := range []*snapshot.Snapshot{first, second, third} {
		s.SetCheckCache(shared)
	}

	require.Error(t, first.Check("/", &snapshot.CheckOptions{}))
	// the tampered entry is shared: its cached failure must surface
	require.Error(t, second.Check("/", &snapshot.CheckOptions{}))
	// everything shared with the others is sound
	require.NoError(t, third.Check("/", &snapshot.CheckOptions{}))
}

// Chunks shared between objects are verified once; a sound shared chunk
// keeps the second object sound, a missing one fails it too.
func TestCheckObjectSharedChunks(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)

	var soundA, soundB, brokenA, brokenB, fastA, fastB objects.MAC
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		rw := snapshot.CovRepositoryWriter(b)
		put := func(chunks [][]byte, missing *objects.Chunk) objects.MAC {
			obj := objects.NewObject()
			h := rw.GetMACHasher()
			for _, data := range chunks {
				mac := rw.ComputeMAC(data)
				require.NoError(t, rw.PutBlob(resources.RT_CHUNK, mac, data, false))
				c := objects.NewChunk()
				c.ContentMAC = mac
				c.Length = uint32(len(data))
				obj.Chunks = append(obj.Chunks, *c)
				h.Write(data)
			}
			if missing != nil {
				obj.Chunks = append(obj.Chunks, *missing)
			}
			copy(obj.ContentMAC[:], h.Sum(nil))
			data, err := obj.Serialize()
			require.NoError(t, err)
			mac := rw.ComputeMAC(data)
			require.NoError(t, rw.PutBlob(resources.RT_OBJECT, mac, data, true))
			return mac
		}

		shared := []byte("shared chunk")
		soundA = put([][]byte{shared}, nil)
		soundB = put([][]byte{shared, []byte("own chunk")}, nil)

		lost := objects.NewChunk()
		lost.ContentMAC = objects.RandomMAC()
		brokenA = put([][]byte{[]byte("x")}, lost)
		brokenB = put([][]byte{[]byte("y")}, lost)

		fastShared := []byte("fast shared chunk")
		fastA = put([][]byte{fastShared}, nil)
		fastB = put([][]byte{fastShared, []byte("fast own")}, nil)

		covWriteFile(t, w, "/placeholder", "x")
	})

	require.NoError(t, snapshot.CovCheckObject(snap, soundA, false))
	require.NoError(t, snapshot.CovCheckObject(snap, soundB, false))

	require.ErrorIs(t, snapshot.CovCheckObject(snap, brokenA, false), snapshot.ErrObjectCorrupted)
	require.ErrorIs(t, snapshot.CovCheckObject(snap, brokenB, false), snapshot.ErrObjectCorrupted)

	require.NoError(t, snapshot.CovCheckObject(snap, fastA, true))
	require.NoError(t, snapshot.CovCheckObject(snap, fastB, true))
}

// A fast check verifies existence only, so it lets a tampered chunk through;
// it must not however make a later full check skip the MAC verification.
func TestCheckFullAfterFastStillDetectsTamperedChunk(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	const content = "the genuine content of the file"

	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		rw := snapshot.CovRepositoryWriter(b)
		require.NoError(t, rw.PutBlob(resources.RT_CHUNK, rw.ComputeMAC([]byte(content)), []byte("tampered bytes"), false))
		covWriteFile(t, w, "/tampered.txt", content)
	})

	require.NoError(t, snap.Check("/", &snapshot.CheckOptions{FastCheck: true}))
	require.Error(t, snap.Check("/", &snapshot.CheckOptions{}))
}

// The cached outcome of checking part of a snapshot must not stand for the
// whole snapshot.
func TestCheckSubpathDoesNotVouchForWholeSnapshot(t *testing.T) {
	t.Parallel()
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	const content = "the genuine content of the file"

	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		rw := snapshot.CovRepositoryWriter(b)
		require.NoError(t, rw.PutBlob(resources.RT_CHUNK, rw.ComputeMAC([]byte(content)), []byte("tampered bytes"), false))
		covWriteFile(t, w, "/tampered.txt", content)
		covWriteFile(t, w, "/fine.txt", "untouched")
	})

	require.NoError(t, snap.Check("/fine.txt", &snapshot.CheckOptions{}))
	require.Error(t, snap.Check("/", &snapshot.CheckOptions{}))
}
