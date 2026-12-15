package repository_test

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/PlakarKorp/kloset/compression"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/repository/state"
	"github.com/PlakarKorp/kloset/resources"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// swapChunks backs up two same-sized files and exchanges their chunks
// inside the packfile, the way a storage backend with write access could.
// Each blob is encoded on its own, so the swapped bytes still decode:
// only the content MAC tells them apart. It returns the two objects.
func swapChunks(t *testing.T, repo *repository.Repository) []*objects.Object {
	files := []ptesting.MockFile{
		ptesting.NewMockDir("/"),
		ptesting.NewMockFile("/a.txt", 0644, strings.Repeat("A", 4096)),
		ptesting.NewMockFile("/b.txt", 0644, strings.Repeat("B", 4096)),
	}
	snap := ptesting.GenerateSnapshot(t, repo, files)
	require.NotNil(t, snap)

	fs, err := snap.Filesystem()
	require.NoError(t, err)

	var objs []*objects.Object
	var locs []state.Location
	for _, p := range []string{"/a.txt", "/b.txt"} {
		entry, err := fs.GetEntry(p)
		require.NoError(t, err)
		require.NotNil(t, entry.ResolvedObject)
		require.Len(t, entry.ResolvedObject.Chunks, 1)
		objs = append(objs, entry.ResolvedObject)

		for de, err := range repo.ListBlobs(resources.RT_CHUNK) {
			require.NoError(t, err)
			if de.Blob == entry.ResolvedObject.Chunks[0].ContentMAC {
				locs = append(locs, de.Location)
			}
		}
	}
	require.Len(t, locs, 2)
	require.Equal(t, locs[0].Packfile, locs[1].Packfile)
	require.Equal(t, locs[0].Length, locs[1].Length)

	rewritePackfile(t, repo, locs[0].Packfile, func(raw []byte) []byte {
		a := raw[uint64(storage.STORAGE_HEADER_SIZE)+locs[0].Offset:][:locs[0].Length]
		b := raw[uint64(storage.STORAGE_HEADER_SIZE)+locs[1].Offset:][:locs[1].Length]
		tmp := make([]byte, len(a))
		copy(tmp, a)
		copy(a, b)
		copy(b, tmp)
		return raw
	})

	return objs
}

func rewritePackfile(t *testing.T, repo *repository.Repository, packfile objects.MAC, edit func(raw []byte) []byte) {
	t.Helper()

	ctx := context.Background()
	store := repo.Store()
	rd, err := store.Get(ctx, storage.StorageResourcePackfile, 0, packfile, nil)
	require.NoError(t, err)
	raw, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.NoError(t, rd.Close())

	require.NoError(t, store.Delete(ctx, storage.StorageResourcePackfile, 0, packfile))
	_, err = store.Put(ctx, storage.StorageResourcePackfile, 0, packfile, bytes.NewReader(edit(raw)))
	require.NoError(t, err)
}

func TestGetBlobRejectsSwappedChunks(t *testing.T) {
	passphrase := []byte("secret")
	for name, pass := range map[string]*[]byte{"plaintext": nil, "encrypted": &passphrase} {
		t.Run(name, func(t *testing.T) {
			repo := ptesting.GenerateRepository(t, nil, nil, pass)
			objs := swapChunks(t, repo)

			var reqs []repository.BlobReq
			for _, obj := range objs {
				mac := obj.Chunks[0].ContentMAC
				reqs = append(reqs, repository.BlobReq{Type: resources.RT_CHUNK, MAC: mac})

				_, err := repo.GetBlob(resources.RT_CHUNK, mac)
				require.ErrorIs(t, err, repository.ErrBlobCorrupted)

				_, err = repo.GetBlobBytes(resources.RT_CHUNK, mac)
				require.ErrorIs(t, err, repository.ErrBlobCorrupted)

				for data, err := range repo.GetObjectContent(obj, 0, 1<<20) {
					require.ErrorIs(t, err, repository.ErrBlobCorrupted)
					require.Nil(t, data)
				}
			}

			count := 0
			for res, err := range repo.GetBlobs(context.Background(), reqs, nil) {
				require.ErrorIs(t, err, repository.ErrBlobCorrupted)
				require.Nil(t, res.Data)
				count++
			}
			require.Equal(t, len(reqs), count)
		})
	}
}

// Headers are stored under the snapshot identifier, not under their own
// MAC: they must still load.
func TestGetBlobSnapshotHeaderNotVerified(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := ptesting.GenerateSnapshot(t, repo, []ptesting.MockFile{ptesting.NewMockDir("/")})
	require.NotNil(t, snap)

	_, err := repo.GetBlobBytes(resources.RT_SNAPSHOT, snap.Header.Identifier)
	require.NoError(t, err)
}

func requireShortRead(t *testing.T, err error) {
	t.Helper()
	require.ErrorIs(t, err, repository.ErrShortRead)
	require.NotErrorIs(t, err, io.EOF)
	require.NotErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestBlobReadsReportCutPackfile(t *testing.T) {
	tests := []struct {
		name string
		left func(state.Location) uint64
	}{
		{"before the blob", func(state.Location) uint64 {
			return uint64(storage.STORAGE_HEADER_SIZE)
		}},
		{"through the blob", func(loc state.Location) uint64 {
			return uint64(storage.STORAGE_HEADER_SIZE) + loc.Offset + uint64(loc.Length)/2
		}},
		{"before the blob's last byte", func(loc state.Location) uint64 {
			return uint64(storage.STORAGE_HEADER_SIZE) + loc.Offset + uint64(loc.Length) - 1
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := ptesting.GenerateRepository(t, nil, nil, nil)
			snap := ptesting.GenerateSnapshot(t, repo, []ptesting.MockFile{
				ptesting.NewMockDir("/"),
				ptesting.NewMockFile("/a.txt", 0644, strings.Repeat("A", 4096)),
			})
			require.NotNil(t, snap)

			fs, err := snap.Filesystem()
			require.NoError(t, err)
			entry, err := fs.GetEntry("/a.txt")
			require.NoError(t, err)
			obj := entry.ResolvedObject
			require.NotNil(t, obj)
			require.Len(t, obj.Chunks, 1)
			mac := obj.Chunks[0].ContentMAC

			var loc state.Location
			for de, err := range repo.ListBlobs(resources.RT_CHUNK) {
				require.NoError(t, err)
				if de.Blob == mac {
					loc = de.Location
				}
			}
			require.NotZero(t, loc.Length)

			rewritePackfile(t, repo, loc.Packfile, func(raw []byte) []byte {
				return raw[:tc.left(loc)]
			})

			_, err = repo.GetPackfileRange(loc)
			requireShortRead(t, err)

			_, err = repo.GetPackfileBlob(loc)
			requireShortRead(t, err)

			_, err = repo.GetBlob(resources.RT_CHUNK, mac)
			requireShortRead(t, err)

			_, err = repo.GetBlobBytes(resources.RT_CHUNK, mac)
			requireShortRead(t, err)

			count := 0
			for data, err := range repo.GetObjectContent(obj, 0, 1<<20) {
				requireShortRead(t, err)
				require.Nil(t, data)
				count++
				break
			}
			require.Equal(t, 1, count)

			count = 0
			reqs := []repository.BlobReq{{Type: resources.RT_CHUNK, MAC: mac}}
			for res, err := range repo.GetBlobs(context.Background(), reqs, nil) {
				requireShortRead(t, err)
				require.Nil(t, res.Data)
				count++
			}
			require.Equal(t, 1, count)
		})
	}
}

func chunkLocation(t *testing.T, repo *repository.Repository, mac objects.MAC) state.Location {
	t.Helper()

	for de, err := range repo.ListBlobs(resources.RT_CHUNK) {
		require.NoError(t, err)
		if de.Blob == mac {
			return de.Location
		}
	}
	require.FailNow(t, "chunk not in the state")
	return state.Location{}
}

func TestGetPackfileRangePaddingPastEnd(t *testing.T) {
	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	content := []byte(strings.Repeat("A", 4096))
	mac := repo.ComputeMAC(content)
	putBlob(t, repo, resources.RT_CHUNK, mac, content)
	loc := chunkLocation(t, repo, mac)

	rewritePackfile(t, repo, loc.Packfile, func(raw []byte) []byte {
		return raw[:uint64(storage.STORAGE_HEADER_SIZE)+loc.Offset+uint64(loc.Length)]
	})
	// the padding is random: read often so that it runs past the cut
	for range 100 {
		data, err := repo.GetBlobBytes(resources.RT_CHUNK, mac)
		require.NoError(t, err)
		require.Equal(t, content, data)
	}
}

func TestGetPackfileRangeKeepsReadError(t *testing.T) {
	repo, store := newHookRepository(t)
	store.get = func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool) {
		rd := io.MultiReader(strings.NewReader("x"), iotest.ErrReader(errInjected))
		return io.NopCloser(rd), nil, res == storage.StorageResourcePackfile
	}

	_, err := repo.GetPackfileRange(state.Location{Length: 16})
	require.ErrorIs(t, err, errInjected)
	require.NotErrorIs(t, err, repository.ErrShortRead)
}

func TestGetPackfileRangeGetError(t *testing.T) {
	// net/http wraps the EOF of a peer that hangs up before answering
	tests := []struct {
		name  string
		err   error
		short bool
	}{
		{"EOF", &url.Error{Op: "Get", URL: "http://store", Err: io.EOF}, true},
		{"unexpected EOF", &url.Error{Op: "Get", URL: "http://store", Err: io.ErrUnexpectedEOF}, true},
		{"other", errInjected, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, store := newHookRepository(t)
			store.get = func(res storage.StorageResource, mac objects.MAC) (io.ReadCloser, error, bool) {
				return nil, tc.err, res == storage.StorageResourcePackfile
			}

			_, err := repo.GetPackfileRange(state.Location{Length: 16})
			if tc.short {
				requireShortRead(t, err)
				return
			}
			require.ErrorIs(t, err, tc.err)
			require.NotErrorIs(t, err, repository.ErrShortRead)
		})
	}
}

func TestGetBlobDecoderEOF(t *testing.T) {
	for _, algorithm := range []string{"LZ4", "GZIP"} {
		t.Run(algorithm, func(t *testing.T) {
			repo := ptesting.GenerateRepositoryWithConfig(t, nil, nil, nil, func(c *storage.Configuration) {
				var err error
				c.Compression, err = compression.LookupDefaultConfiguration(algorithm)
				require.NoError(t, err)
			})
			content := []byte(strings.Repeat("A", 4096))
			mac := repo.ComputeMAC(content)
			putBlob(t, repo, resources.RT_CHUNK, mac, content)
			loc := chunkLocation(t, repo, mac)

			eofs := 0
			start := uint64(storage.STORAGE_HEADER_SIZE) + loc.Offset
			for bit := range min(loc.Length, 24) * 8 {
				flip := func(raw []byte) []byte {
					raw[start+uint64(bit/8)] ^= 1 << (bit % 8)
					return raw
				}
				rewritePackfile(t, repo, loc.Packfile, flip)

				_, err := repo.GetBlob(resources.RT_CHUNK, mac)
				require.NotErrorIs(t, err, io.EOF)
				require.NotErrorIs(t, err, io.ErrUnexpectedEOF)
				if err != nil && strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
					require.ErrorIs(t, err, repository.ErrBlobCorrupted)
					eofs++
				}

				rewritePackfile(t, repo, loc.Packfile, flip)
			}
			require.NotZero(t, eofs, "no flip made the decompressor run out of bytes")
		})
	}
}

func TestGetPackfileBlobEmptyRange(t *testing.T) {
	passphrase := []byte("secret")
	for name, pass := range map[string]*[]byte{"plaintext": nil, "encrypted": &passphrase} {
		t.Run(name, func(t *testing.T) {
			repo := ptesting.GenerateRepositoryWithConfig(t, nil, nil, pass, func(c *storage.Configuration) {
				var err error
				c.Compression, err = compression.LookupDefaultConfiguration("GZIP")
				require.NoError(t, err)
			})
			content := []byte(strings.Repeat("A", 4096))
			mac := repo.ComputeMAC(content)
			putBlob(t, repo, resources.RT_CHUNK, mac, content)
			loc := chunkLocation(t, repo, mac)

			// a decoder handed no bytes fails with io.EOF
			_, err := repo.GetPackfileBlob(state.Location{Packfile: loc.Packfile, Offset: loc.Offset})
			require.NotErrorIs(t, err, io.EOF)
			require.ErrorIs(t, err, repository.ErrBlobCorrupted)
		})
	}
}
