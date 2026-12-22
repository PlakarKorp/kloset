package repository

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"iter"
	"math"
	"math/big"
	"math/bits"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	chunkers "github.com/PlakarKorp/go-cdc-chunkers"
	_ "github.com/PlakarKorp/go-cdc-chunkers/chunkers/fastcdc"
	_ "github.com/PlakarKorp/go-cdc-chunkers/chunkers/ultracdc"
	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/compression"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/encryption"
	"github.com/PlakarKorp/kloset/events"
	"github.com/PlakarKorp/kloset/hashing"
	"github.com/PlakarKorp/kloset/iostat"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/packfile"
	"github.com/PlakarKorp/kloset/repository/state"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/throttle"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/google/uuid"
)

var (
	ErrPackfileNotFound = errors.New("packfile not found")
	ErrBlobNotFound     = errors.New("blob not found")
	ErrBlobTooLarge     = errors.New("blob exceeds its size limit")
	ErrBlobCorrupted    = errors.New("blob corrupted")
	ErrNotReadable      = errors.New("repository is not readable")
	ErrShortRead        = errors.New("short read")
	ErrLockUnreadable   = errors.New("lock unreadable")
)

// HasherPool pools hash.Hash instances
type HasherPool struct {
	pool sync.Pool
}

var macHasherPool *HasherPool = nil

// NewHasherPool creates a new hasher pool
func NewHasherPool(newHasher func() hash.Hash) *HasherPool {
	return &HasherPool{
		pool: sync.Pool{
			New: func() interface{} {
				return newHasher()
			},
		},
	}
}

// Get retrieves a hasher from the pool
func (hp *HasherPool) Get() hash.Hash {
	hasher := hp.pool.Get().(hash.Hash)
	hasher.Reset()
	return hasher
}

// Put returns a hasher to the pool
func (hp *HasherPool) Put(hasher hash.Hash) {
	hp.pool.Put(hasher)
}

type Repository struct {
	store         storage.Store
	state         *state.LocalState
	configuration storage.Configuration
	appContext    *kcontext.KContext

	secret []byte

	ioStats *iostat.IOTracker

	// XXX: Maybe find a better place for those, right now it's here because
	// it's the omni present object.
	ImportStats *iostat.IOTracker
	ExportStats *iostat.IOTracker

	throttler *throttle.Throttler

	storageSize      int64
	storageSizeDirty bool

	macHasherPool *HasherPool

	NoStateToLocalDisk bool
}

func Inexistent(ctx *kcontext.KContext, store storage.Store) *Repository {
	return &Repository{
		store:            store,
		configuration:    *storage.NewConfiguration(),
		appContext:       ctx,
		storageSize:      -1,
		storageSizeDirty: true,
		ioStats:          iostat.New(),
		ImportStats:      iostat.New(),
		ExportStats:      iostat.New(),
	}
}

type RepositoryOpts struct {
	DoRebuild    bool // Rebuild the state cache.
	RWStateCache bool // Sets the state cache as writable

	MaxReadRate  int64 // 0 is unlimited
	MaxWriteRate int64 // 0 is unlimited
}

// New API to construct a repository, covering all cases rather than having
// multiple constructors.
// A nil opts give you a read-only state cache, no state rebuild.
func NewRepository(ctx *kcontext.KContext, secret []byte, store storage.Store, config []byte, opts *RepositoryOpts) (*Repository, error) {
	t0 := time.Now()
	defer func() {
		ctx.GetLogger().Trace("repository", "NewRepository(store=%p): %s", store, time.Since(t0))
	}()

	if opts == nil {
		opts = &RepositoryOpts{}
	}

	var hasher hash.Hash
	if secret != nil {
		hasher = hashing.GetMACHasher(storage.DEFAULT_HASHING_ALGORITHM, secret)
	} else {
		hasher = hashing.GetHasher(storage.DEFAULT_HASHING_ALGORITHM)
	}

	version, unwrappedConfigRd, err := storage.Deserialize(hasher, resources.RT_CONFIG, io.NopCloser(bytes.NewReader(config)))
	if err != nil {
		return nil, err
	}

	if !versioning.IsCompatibleWithCurrentVersion(resources.RT_CONFIG, version) {
		return nil, fmt.Errorf("config version %q is newer than current version %q",
			version, versioning.GetCurrentVersion(resources.RT_CONFIG))
	}

	unwrappedConfig, err := io.ReadAll(unwrappedConfigRd)
	if err != nil {
		return nil, err
	}

	configInstance, err := storage.NewConfigurationFromBytes(version, unwrappedConfig)
	if err != nil {
		return nil, err
	}

	r := &Repository{
		store:            store,
		configuration:    *configInstance,
		appContext:       ctx,
		secret:           secret,
		storageSize:      -1,
		storageSizeDirty: true,
		ioStats:          iostat.New(),
		ImportStats:      iostat.New(),
		ExportStats:      iostat.New(),
	}

	if opts.MaxReadRate != 0 || opts.MaxWriteRate != 0 {
		r.throttler = throttle.NewThrottler(opts.MaxReadRate, opts.MaxWriteRate)
		r.store = NewThrottledStore(store, r.throttler)
	}

	cacheInstance, err := caching.NewSQLState(r.stateCacheDir(), !opts.RWStateCache)
	if err != nil {
		return nil, err
	}

	r.state, err = state.NewLocalState(cacheInstance)
	if err != nil {
		cacheInstance.Close()
		return nil, err
	}

	r.macHasherPool = NewHasherPool(func() hash.Hash {
		hasher := r.GetMACHasher()
		hasher.Reset()
		return hasher
	})

	if opts.DoRebuild {
		if err := r.RebuildState(); err != nil {
			cacheInstance.Close()
			return nil, err
		}
	}

	return r, nil
}

// Deprecated: Use NewRepository.
func New(ctx *kcontext.KContext, secret []byte, store storage.Store, config []byte) (*Repository, error) {
	return NewRepository(ctx, secret, store, config, &RepositoryOpts{DoRebuild: true, RWStateCache: true})
}

// Deprecated: Use NewRepository.
func NewNoRebuild(ctx *kcontext.KContext, secret []byte, store storage.Store, config []byte, readonlyCache bool) (*Repository, error) {
	return NewRepository(ctx, secret, store, config, &RepositoryOpts{DoRebuild: false, RWStateCache: !readonlyCache})
}

func (r *Repository) Emitter(workflow string) *events.Emitter {
	return r.AppContext().Events().NewRepositoryEmitter(r.Configuration().RepositoryID, workflow)
}

// Use this function when you need to create local files/directories keyed by
// your repository. Do not use the repository UUID as it's public and non
// encrypted and can be abused.
func (r *Repository) CacheID() uuid.UUID {
	var hasher hash.Hash
	if r.secret != nil {
		hasher = hashing.GetMACHasher(storage.DEFAULT_HASHING_ALGORITHM, r.secret)
	} else {
		hasher = hashing.GetHasher(storage.DEFAULT_HASHING_ALGORITHM)
	}
	hasher.Write(r.configuration.RepositoryID[:])

	var id uuid.UUID
	copy(id[:], hasher.Sum(nil))
	return id
}

// XXX: Small layer violation, but this helps us steer away from the caching
// Manager. Trust the process (TM)
func (r *Repository) stateCacheDir() string {
	return path.Join(r.AppContext().CacheDir, caching.CACHE_VERSION, "store", r.CacheID().String())
}

func (r *Repository) getStateFilePath(stateID objects.MAC) string {
	return path.Join(r.stateCacheDir(), fmt.Sprintf("%x.state", stateID))
}

func TopoSort(states []objects.MAC, getParent func(stateID objects.MAC) (objects.MAC, error)) ([]objects.MAC, error) {
	// Parent to children map, we reverse the arrows of the graph because it
	// makes it way easier given the kind of graph we deal with (only one
	// parent)
	dag := map[objects.MAC][]objects.MAC{}
	S := []objects.MAC{}
	for _, stateID := range states {
		p, err := getParent(stateID)
		if err != nil {
			return nil, err
		}

		// There are two ways to be a "root", either the state is a true root
		// (on a fresh repository for example), and its parent is Nil, or it's a
		// so called  "subroot" because we are processing a sub part of the
		// graph. If we already have ingested states, and we ingest a bunch more
		// we do not consider the full graph, only the graph that is composed of
		// the current states we ingest. As such a "pseudo root" is a state for
		// which its parent is not part of the set of states we are ingesting.
		if p == objects.NilMac {
			S = append(S, stateID)
		} else {
			found := false
			for _, otherState := range states {
				if p == otherState {
					found = true
					break
				}
			}

			if !found {
				S = append(S, stateID)
			}
		}

		dag[p] = append(dag[p], stateID)
	}

	orderedStates := make([]objects.MAC, 0, len(states))
	for len(S) != 0 {
		n := S[len(S)-1]
		S = S[:len(S)-1]

		orderedStates = append(orderedStates, n)
		// We can simply do this (as opposed to the more complex Kahn's
		// algorithm because by definition our states only have one parent.
		S = append(S, dag[n]...)
	}

	return orderedStates, nil
}

func (r *Repository) RebuildState() error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "rebuildState(): %s", time.Since(t0))
	}()

	// identify local states
	localStates, err := r.state.GetStates()
	if err != nil {
		return err
	}

	// identify remote states
	remoteStates, err := r.GetStates()
	if err != nil {
		return err
	}

	remoteStatesMap := make(map[objects.MAC]struct{})
	for _, stateID := range remoteStates {
		remoteStatesMap[stateID] = struct{}{}
	}

	// build delta of local and remote states
	localStatesMap := make(map[objects.MAC]struct{})
	outdatedStates := make([]objects.MAC, 0)
	for stateID := range localStates {
		localStatesMap[stateID] = struct{}{}

		if _, exists := remoteStatesMap[stateID]; !exists {
			outdatedStates = append(outdatedStates, stateID)
		}
	}

	missingStates := make([]objects.MAC, 0)
	for _, stateID := range remoteStates {
		if _, exists := localStatesMap[stateID]; !exists {
			missingStates = append(missingStates, stateID)
		}
	}

	// We need to order the states in a "partial topological order". Same parent
	// state can be in any order.
	// When ingesting state onto an existing local tree of states we just build
	// a "partial topological order" out of that subtree not the full tree, this
	// is safe for reasons outside the scope of this comment, but basically the
	// Lock that maintenance is taking is enough to guarantee it.
	orderedStates, err := TopoSort(missingStates, func(stateID objects.MAC) (objects.MAC, error) {
		remoteStateRd, v, err := r.GetState(stateID)
		if err != nil {
			return objects.NilMac, err
		}

		hdr, err := state.ReadHeader(remoteStateRd, v)
		remoteStateRd.Close()
		if err != nil {
			return objects.NilMac, err
		}

		return hdr.Parent, nil
	})
	if err != nil {
		return err
	}

	rebuilt := false
	for _, stateID := range orderedStates {
		remoteStateRd, v, err := r.GetState(stateID)
		if err != nil {
			return err
		}

		err = r.state.MergeState(stateID, remoteStateRd, v)
		remoteStateRd.Close()

		if err != nil {
			return err
		}

		rebuilt = true
	}

	// delete local states that are not present in remote
	for _, stateID := range outdatedStates {
		if err := r.state.DelState(stateID); err != nil {
			return err
		}
		rebuilt = true
	}

	// The first Serial id is our repository ID, this allows us to deal
	// naturally with concurrent first backups.
	r.state.UpdateSerialOr(r.configuration.RepositoryID)

	if rebuilt {
		r.storageSizeDirty = true
	}

	return nil
}

func (r *Repository) IngestStateFile(stateID objects.MAC) error {
	statePath := r.getStateFilePath(stateID)
	rd, v, err := r.OpenStateFromStateFile(statePath)
	if err != nil {
		return err
	}

	if err = r.state.MergeState(stateID, rd, v); err != nil {
		rd.Close()
		return err
	}

	// We can't defer this one, because of windows.
	rd.Close()

	if err := os.Remove(statePath); err != nil {
		return err
	}

	return nil
}

// RebuildLegacyState synchronizes ls, a LegacyState over the old pebble
// repository cache, with the repository's state files: it merges the states
// present remotely but missing locally, and drops the local states unknown to
// the repository. Unlike the regular rebuild it does not touch the
// repository's own local state.
//
// Deprecated: exists only for `plakar repair` and is removed with it.
func (r *Repository) RebuildLegacyState(ls *state.LegacyState) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "rebuildLegacyState(): %s", time.Since(t0))
	}()

	localStates, err := ls.GetStates()
	if err != nil {
		return err
	}

	// identify remote states
	remoteStates, err := r.GetStates()
	if err != nil {
		return err
	}

	remoteStatesMap := make(map[objects.MAC]struct{})
	for _, stateID := range remoteStates {
		remoteStatesMap[stateID] = struct{}{}
	}

	// build delta of local and remote states
	localStatesMap := make(map[objects.MAC]struct{})
	outdatedStates := make([]objects.MAC, 0)
	for stateID := range localStates {
		localStatesMap[stateID] = struct{}{}

		if _, exists := remoteStatesMap[stateID]; !exists {
			outdatedStates = append(outdatedStates, stateID)
		}
	}

	missingStates := make([]objects.MAC, 0)
	for _, stateID := range remoteStates {
		if _, exists := localStatesMap[stateID]; !exists {
			missingStates = append(missingStates, stateID)
		}
	}

	orderedStates, err := TopoSort(missingStates, func(stateID objects.MAC) (objects.MAC, error) {
		remoteStateRd, v, err := r.GetState(stateID)
		if err != nil {
			return objects.NilMac, err
		}

		hdr, err := state.ReadHeader(remoteStateRd, v)
		remoteStateRd.Close()
		if err != nil {
			return objects.NilMac, err
		}

		return hdr.Parent, nil
	})
	if err != nil {
		return err
	}

	for _, stateID := range orderedStates {
		remoteStateRd, v, err := r.GetState(stateID)
		if err != nil {
			return err
		}

		err = ls.MergeState(stateID, remoteStateRd, v)
		remoteStateRd.Close()

		if err != nil {
			return err
		}
	}

	// delete local states that are not present in remote
	for _, stateID := range outdatedStates {
		if err := ls.DelState(stateID); err != nil {
			return err
		}
	}

	return nil
}

func (r *Repository) AppContext() *kcontext.KContext {
	return r.appContext
}

func (r *Repository) Store() storage.Store {
	return r.store
}

func (r *Repository) CheckReadable() error {
	mode, err := r.store.Mode(r.appContext)
	if err != nil {
		return err
	}
	if mode&storage.ModeRead == 0 {
		return ErrNotReadable
	}
	return nil
}

func (r *Repository) StorageSize() (int64, error) {
	if r.storageSizeDirty {
		size, err := r.store.Size(r.appContext)
		if err != nil {
			return 0, err
		}

		r.storageSize = size
		r.storageSizeDirty = false
	}
	return r.storageSize, nil
}

func (r *Repository) IOStats() *iostat.IOTracker {
	return r.ioStats
}

func (r *Repository) RBytes() int64 {
	return int64(r.ioStats.Read.Stats().TotalBytes)
}

func (r *Repository) WBytes() int64 {
	return int64(r.ioStats.Write.Stats().TotalBytes)
}

func (r *Repository) Close() error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "Close(): %s", time.Since(t0))
	}()

	if r.state != nil {
		return r.state.Close()
	}

	return nil
}

func (r *Repository) decode(input io.ReadCloser) (io.ReadCloser, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "decode: %s", time.Since(t0))
	}()

	stream := input
	if r.secret != nil {
		tmp, err := encryption.DecryptStream(r.configuration.Encryption, r.secret, stream)
		if err != nil {
			return nil, err
		}
		stream = tmp
	}

	if r.configuration.Compression != nil {
		tmp, err := compression.InflateStream(r.configuration.Compression.Algorithm, stream)
		if err != nil {
			return nil, err
		}
		stream = tmp
	}

	return stream, nil
}

func (r *Repository) encode(input io.Reader) (io.Reader, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "Encode: %s", time.Since(t0))
	}()

	stream := input
	if r.configuration.Compression != nil {
		tmp, err := compression.DeflateStream(r.configuration.Compression.Algorithm, stream)
		if err != nil {
			return nil, err
		}
		stream = tmp
	}

	if r.secret != nil {
		tmp, err := encryption.EncryptStream(r.configuration.Encryption, r.secret, stream)
		if err != nil {
			return nil, err
		}
		stream = tmp
	}

	return stream, nil
}

// Ceilings on how far a stored blob may expand when it is decoded. Without
// one, a corrupt or tampered blob of a few megabytes inflates to gigabytes
// in io.ReadAll and takes the process down.
const (
	// maxObjectBlobSize bounds an object, whose chunk list grows with the
	// file: at about 56 bytes a chunk this is a file of 17 million chunks.
	maxObjectBlobSize = 1 << 30

	// maxMetadataBlobSize bounds every other blob in a packfile: btree
	// nodes, vfs entries, headers, summaries, signatures and the packfile
	// footer, which are all kilobytes.
	maxMetadataBlobSize = 64 << 20
)

// maxIndexSize bounds a packfile index of stored bytes. Each record holds
// a distinct MAC, so the index never compresses by more than a few times.
func maxIndexSize(stored int) int64 {
	return max(maxMetadataBlobSize, 8*int64(stored))
}

// blobLimit is the decoded-size ceiling for a blob of Type.
func (r *Repository) blobLimit(Type resources.Type) int64 {
	switch Type {
	case resources.RT_CHUNK:
		if m := r.configuration.Chunking.MaxSize; m > 0 {
			return int64(m)
		}
		return maxMetadataBlobSize
	case resources.RT_OBJECT:
		return maxObjectBlobSize
	default:
		return maxMetadataBlobSize
	}
}

// decodeError turns a decoder's EOF into ErrBlobCorrupted. Not %w: callers
// take any EOF, wrapped or not, for the end of their data.
func decodeError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %v", ErrBlobCorrupted, err)
	}
	return err
}

// decodeBounded decodes buffer and fails with ErrBlobTooLarge instead of
// returning more than limit bytes.
func (r *Repository) decodeBounded(buffer []byte, limit int64) ([]byte, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "decode(%d bytes): %s", len(buffer), time.Since(t0))
	}()

	rd, err := r.decode(io.NopCloser(bytes.NewBuffer(buffer)))
	if err != nil {
		return nil, decodeError(err)
	}
	// Closing releases the decoding goroutines when the read stops short.
	defer rd.Close()

	decoded, err := io.ReadAll(io.LimitReader(rd, limit+1))
	if err != nil {
		return nil, decodeError(err)
	}
	if int64(len(decoded)) > limit {
		return nil, fmt.Errorf("%w: %d stored bytes decode past %d bytes", ErrBlobTooLarge, len(buffer), limit)
	}
	return decoded, nil
}

// decodeBuffer decodes a blob stored under mac and checks that it is the
// blob the state recorded there: each blob is encoded on its own, so one
// moved into another blob's slot still decodes cleanly. Snapshot headers
// and signatures are stored under the snapshot identifier rather than
// under their own MAC, so only their size is checked.
func (r *Repository) decodeBuffer(buffer []byte, Type resources.Type, mac objects.MAC) ([]byte, error) {
	decoded, err := r.decodeBounded(buffer, r.blobLimit(Type))
	if err != nil {
		return nil, err
	}

	if Type == resources.RT_SNAPSHOT || Type == resources.RT_SIGNATURE {
		return decoded, nil
	}

	if r.ComputeMAC(decoded) != mac {
		return nil, ErrBlobCorrupted
	}

	return decoded, nil
}

func (r *Repository) encodeBuffer(buffer []byte) ([]byte, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "Encode(%d): %s", len(buffer), time.Since(t0))
	}()

	rd, err := r.encode(bytes.NewBuffer(buffer))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(rd)
}

func (r *Repository) GetMACHasher() hash.Hash {
	secret := r.secret
	if secret == nil {
		// unencrypted repo, derive 32-bytes "secret" from RepositoryID
		// so ComputeMAC can be used similarly to encrypted repos
		hasher := hashing.GetHasher(r.Configuration().Hashing.Algorithm)
		hasher.Write(r.configuration.RepositoryID[:])
		secret = hasher.Sum(nil)
	}
	return hashing.GetMACHasher(r.Configuration().Hashing.Algorithm, secret)
}

func (r *Repository) GetPooledMACHasher() (hash.Hash, func()) {
	hasher := r.macHasherPool.Get()
	return hasher, func() {
		r.macHasherPool.Put(hasher)
	}
}

func (r *Repository) ComputeMAC(data []byte) objects.MAC {
	hasher, release := r.GetPooledMACHasher()
	hasher.Write(data)
	result := hasher.Sum(nil)
	release()

	if len(result) != 32 {
		panic("hasher returned invalid length")
	}

	var mac objects.MAC
	copy(mac[:], result)

	return mac
}

func (r *Repository) Chunker(rd io.Reader) (*chunkers.Chunker, error) {
	chunkingAlgorithm := r.configuration.Chunking.Algorithm
	chunkingMinSize := r.configuration.Chunking.MinSize
	chunkingNormalSize := r.configuration.Chunking.NormalSize
	chunkingMaxSize := r.configuration.Chunking.MaxSize

	return chunkers.NewChunker(strings.ToLower(chunkingAlgorithm), rd, &chunkers.ChunkerOpts{
		MinSize:    int(chunkingMinSize),
		NormalSize: int(chunkingNormalSize),
		MaxSize:    int(chunkingMaxSize),
	})
}

func (r *Repository) NewRepositoryWriter(cache *caching.ScanCache, id objects.MAC, typ RepositoryType, tmpPackfileDir string) *RepositoryWriter {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "NewRepositoryWriter(): %s", time.Since(t0))
	}()

	return r.newRepositoryWriter(cache, id, typ, tmpPackfileDir)
}

func (r *Repository) Origin() string {
	return r.store.Origin()
}

func (r *Repository) Root() string {
	return r.store.Root()
}

func (r *Repository) Type() string {
	return r.store.Type()
}

func (r *Repository) Configuration() storage.Configuration {
	return r.configuration
}

func (r *Repository) DeleteSnapshot(snapshotID objects.MAC) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "DeleteSnapshot(%x): %s", snapshotID, time.Since(t0))
	}()

	return r.DeleteSnapshots([]objects.MAC{snapshotID})
}

func (r *Repository) DeleteSnapshots(snapshotIDs []objects.MAC) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "DeleteSnapshots(%d): %s", len(snapshotIDs), time.Since(t0))
	}()

	if len(snapshotIDs) == 0 {
		return nil
	}

	identifier := objects.RandomMAC()
	sc, err := r.AppContext().GetCache().Scan(identifier)
	if err != nil {
		return err
	}
	deltaState := r.state.Derive(sc)

	for _, snapshotID := range snapshotIDs {
		if err := deltaState.ColourResource(resources.RT_SNAPSHOT, snapshotID); err != nil {
			return err
		}
	}

	buffer := &bytes.Buffer{}
	if err := deltaState.SerializeToStream(buffer); err != nil {
		return err
	}

	mac := r.ComputeMAC(buffer.Bytes())
	return r.PutState(mac, buffer)
}

func (r *Repository) unrollResourceList(ctx context.Context, resourceType integration.StorageResource) ([]objects.MAC, error) {
	res := make([]objects.MAC, 0)
	for resource, err := range r.store.List(ctx, resourceType, 0) {
		if err != nil {
			return nil, err
		}
		res = append(res, resource.MAC)
	}
	return res, nil
}

func (r *Repository) GetStates() ([]objects.MAC, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetStates(): %s", time.Since(t0))
	}()

	return r.unrollResourceList(r.appContext, storage.StorageResourceState)
}

func (r *Repository) OpenStateFromStateFile(file string) (io.ReadCloser, versioning.Version, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "OpenStateFromStateFile(%s): %s", file, time.Since(t0))
	}()

	tmpStateFile, err := os.Open(file)
	if err != nil {
		return nil, 0, err
	}

	version, rd, err := storage.Deserialize(r.GetMACHasher(), resources.RT_STATE, tmpStateFile)
	if err != nil {
		tmpStateFile.Close()
		return nil, 0, err
	}

	if !versioning.IsCompatibleWithCurrentVersion(resources.RT_STATE, version) {
		tmpStateFile.Close()
		return nil, 0, fmt.Errorf("state(%x) version %q is newer than current version %q",
			file, version, versioning.GetCurrentVersion(resources.RT_STATE))
	}

	rd, err = r.decode(rd)
	if err != nil {
		tmpStateFile.Close()
		return nil, 0, err
	}
	return rd, version, nil
}

func (r *Repository) GetState(mac objects.MAC) (io.ReadCloser, versioning.Version, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetState(%x): %s", mac, time.Since(t0))
	}()

	raw, err := r.store.Get(r.appContext, storage.StorageResourceState, 0, mac, nil)
	if err != nil {
		return nil, 0, err
	}

	version, rd, err := storage.Deserialize(r.GetMACHasher(), resources.RT_STATE, raw)
	if err != nil {
		raw.Close()
		return nil, 0, err
	}

	if !versioning.IsCompatibleWithCurrentVersion(resources.RT_STATE, version) {
		raw.Close()
		return nil, 0, fmt.Errorf("state(%x) version %q is newer than current version %q",
			mac, version, versioning.GetCurrentVersion(resources.RT_STATE))
	}

	rd, err = r.decode(rd)
	if err != nil {
		raw.Close()
		return nil, 0, err
	}

	return rd, version, err
}

func (r *Repository) PutState(mac objects.MAC, rd io.Reader) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "PutState(%x, ...): %s", mac, time.Since(t0))
	}()

	rd, err := r.encode(rd)
	if err != nil {
		return err
	}

	rd, err = storage.Serialize(r.GetMACHasher(), resources.RT_STATE, versioning.GetCurrentVersion(resources.RT_STATE), rd)
	if err != nil {
		return err
	}

	if !r.NoStateToLocalDisk {
		tmpStateFile, err := os.Create(r.getStateFilePath(mac))
		if err != nil {
			return err
		}
		defer tmpStateFile.Close()

		rd = io.TeeReader(rd, tmpStateFile)
	}

	span := r.ioStats.GetWriteSpan()
	nbytes, err := r.store.Put(r.appContext, storage.StorageResourceState, 0, mac, rd)
	if nbytes > 0 {
		span.Add(nbytes)
	}
	return err
}

func (r *Repository) DeleteState(mac objects.MAC) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "DeleteState(%x, ...): %s", mac, time.Since(t0))
	}()

	return r.store.Delete(r.appContext, storage.StorageResourceState, 0, mac)
}

func (r *Repository) GetPackfiles() ([]objects.MAC, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetPackfiles(): %s", time.Since(t0))
	}()

	return r.unrollResourceList(r.appContext, storage.StorageResourcePackfile)
}

func (r *Repository) GetPackfile(mac objects.MAC) (*packfile.PackfileInMemory, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetPackfile(%x, ...): %s", mac, time.Since(t0))
	}()

	hasher := r.GetMACHasher()

	rd, err := r.store.Get(r.appContext, storage.StorageResourcePackfile, 0, mac, nil)
	if err != nil {
		return nil, err
	}

	defer rd.Close()
	packfileVersion, rd, err := storage.Deserialize(hasher, resources.RT_PACKFILE, rd)
	if err != nil {
		return nil, err
	}

	if !versioning.IsCompatibleWithCurrentVersion(resources.RT_PACKFILE, packfileVersion) {
		return nil, fmt.Errorf("packfile(%x) version %q is newer than current version %q",
			mac, packfileVersion, versioning.GetCurrentVersion(resources.RT_PACKFILE))
	}

	rawPackfile, err := io.ReadAll(rd)
	if err != nil {
		return nil, err
	}

	if len(rawPackfile) < 4 {
		return nil, fmt.Errorf("packfile(%x): %d bytes is too short to hold a footer length", mac, len(rawPackfile))
	}

	footerBufLength := binary.LittleEndian.Uint32(rawPackfile[len(rawPackfile)-4:])
	rawPackfile = rawPackfile[:len(rawPackfile)-4]

	// compared as uint64 so a length near 2^32 cannot go negative through int() on 32-bit
	if uint64(footerBufLength) > uint64(len(rawPackfile)) {
		return nil, fmt.Errorf("packfile(%x): footer length %d exceeds the %d bytes left", mac, footerBufLength, len(rawPackfile))
	}

	footerbuf := rawPackfile[len(rawPackfile)-int(footerBufLength):]
	rawPackfile = rawPackfile[:len(rawPackfile)-int(footerBufLength)]

	footerbuf, err = r.decodeBounded(footerbuf, maxMetadataBlobSize)
	if err != nil {
		return nil, err
	}

	footer, err := packfile.NewInMemoryFooterFromBytes(packfileVersion, footerbuf)
	if err != nil {
		return nil, err
	}

	// compared as uint64 so an offset beyond int range cannot go negative through int() on 32-bit
	if footer.IndexOffset > uint64(len(rawPackfile)) {
		return nil, fmt.Errorf("packfile(%x): index offset %d exceeds the %d bytes left", mac, footer.IndexOffset, len(rawPackfile))
	}

	indexbuf := rawPackfile[int(footer.IndexOffset):]
	rawPackfile = rawPackfile[:int(footer.IndexOffset)]

	indexbuf, err = r.decodeBounded(indexbuf, maxIndexSize(len(indexbuf)))
	if err != nil {
		return nil, err
	}

	hasher.Reset()
	hasher.Write(indexbuf)

	if !bytes.Equal(hasher.Sum(nil), footer.IndexMAC[:]) {
		return nil, fmt.Errorf("packfile: index MAC mismatch")
	}

	rawPackfile = append(rawPackfile, indexbuf...)
	rawPackfile = append(rawPackfile, footerbuf...)

	hasher.Reset()
	p, err := packfile.NewPackfileInMemoryFromBytes(hasher, packfileVersion, rawPackfile)
	if err != nil {
		return nil, err
	}

	return p, nil
}

func padmeLength(L uint32) (uint32, error) {
	// Determine the bit-length of L.
	bitLen := 32 - bits.LeadingZeros32(L)

	// Compute overhead as 2^(floor(bitLen/2)).
	overhead := uint32(1 << (bitLen / 2))
	if L > math.MaxUint32-overhead {
		return 0, fmt.Errorf("%w: %d stored bytes leave no room for the read padding", ErrBlobTooLarge, L)
	}

	// Generate a random number r in [0, overhead)
	rBig, err := rand.Int(rand.Reader, big.NewInt(int64(overhead)))
	if err != nil {
		return 0, err
	}
	r := uint32(rBig.Int64())

	return r, nil
}

func randomShift(n uint32) (uint64, error) {
	if n == 0 {
		return 0, nil
	}

	max := big.NewInt(int64(n) + 1)
	r, err := rand.Int(rand.Reader, max)
	if err != nil {
		return 0, err
	}

	return uint64(r.Int64()), nil
}

func (r *Repository) GetPackfileRange(loc state.Location) ([]byte, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetPackfileRange(%x, %d, %d): %s", loc.Packfile, loc.Offset, loc.Length, time.Since(t0))
	}()

	offset := loc.Offset
	length := loc.Length

	overhead, err := padmeLength(length)
	if err != nil {
		return nil, fmt.Errorf("packfile %x at %d: %w", loc.Packfile, loc.Offset, err)
	}

	offsetDelta, err := randomShift(overhead)
	if err != nil {
		return nil, err
	}
	if offsetDelta > offset {
		offsetDelta = offset
	}
	lengthDelta := uint32(uint64(overhead) - offsetDelta)

	realLen := length + uint32(offsetDelta) + lengthDelta
	span := r.ioStats.GetReadSpan()
	rd, err := r.store.Get(r.appContext, storage.StorageResourcePackfile, 0, loc.Packfile, &storage.Range{
		Offset: offset + uint64(storage.STORAGE_HEADER_SIZE) - offsetDelta,
		Length: realLen,
	})
	// a store may fail with the EOF of a connection that dropped
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, fmt.Errorf("packfile %x at %d: %w: %v", loc.Packfile, loc.Offset, ErrShortRead, err)
	}
	if err != nil {
		return nil, err
	}

	// discard the first offsetDelta bytes
	data := make([]byte, realLen)
	n, err := io.ReadFull(rd, data)
	if n > 0 {
		span.Add(int64(n))
	}
	rd.Close()
	// the trailing padding may run past the end of the packfile
	if errors.Is(err, io.ErrUnexpectedEOF) && uint64(n) >= offsetDelta+uint64(length) {
		err = nil
	}
	// not %w: callers take any EOF, wrapped or not, for the end of their data
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, fmt.Errorf("packfile %x at %d: %w: %v", loc.Packfile, loc.Offset, ErrShortRead, err)
	}
	if err != nil {
		return nil, err
	}

	// discard the first offsetDelta bytes and last lengthDelta bytes
	return data[offsetDelta : length+uint32(offsetDelta)], nil
}

// GetPackfileBlob reads a blob by location alone, so it neither knows the
// MAC to check it against nor its type: it only gets the widest ceiling.
// GetBlob knows both and verifies what it decodes.
func (r *Repository) GetPackfileBlob(loc state.Location) (io.ReadSeeker, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetPackfileBlob(%x, %d, %d): %s", loc.Packfile, loc.Offset, loc.Length, time.Since(t0))
	}()

	data, err := r.GetPackfileRange(loc)
	if err != nil {
		return nil, err
	}

	decoded, err := r.decodeBounded(data, maxObjectBlobSize)
	if err != nil {
		return nil, fmt.Errorf("packfile %x at %d: %w", loc.Packfile, loc.Offset, err)
	}

	return bytes.NewReader(decoded), nil
}

// Deletes a packfile from the store. Warning this is a true delete and is unrecoverable.
func (r *Repository) DeletePackfile(mac objects.MAC) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "DeletePackfile(%x): %s", mac, time.Since(t0))
	}()

	return r.store.Delete(r.appContext, storage.StorageResourcePackfile, 0, mac)
}

func (r *Repository) HasDeletedPackfile(mac objects.MAC) (bool, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "HasDeletedPackfile(%x): %s", mac, time.Since(t0))
	}()

	return r.state.HasColouredResource(resources.RT_PACKFILE, mac)
}

func (r *Repository) ListColouredPackfiles() iter.Seq2[objects.MAC, time.Time] {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "ListColouredPackfiles(): %s", time.Since(t0))
	}()

	return func(yield func(objects.MAC, time.Time) bool) {
		for snap, err := range r.state.ListColouredResources(resources.RT_PACKFILE) {

			if err != nil {
				r.Logger().Error("Failed to fetch deleted packfile %s", err)
			}

			if !yield(snap.Blob, snap.When) {
				return
			}
		}
	}
}

func (r *Repository) ListDeletedSnapShots() iter.Seq2[objects.MAC, time.Time] {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "ListDeletedSnapShots(): %s", time.Since(t0))
	}()

	return func(yield func(objects.MAC, time.Time) bool) {
		for snap, err := range r.state.ListColouredResources(resources.RT_SNAPSHOT) {

			if err != nil {
				r.Logger().Error("Failed to fetch deleted snapshot %s", err)
			}

			if !yield(snap.Blob, snap.When) {
				return
			}
		}
	}
}

func (r *Repository) GetPackfileForBlob(Type resources.Type, mac objects.MAC) (objects.MAC, bool, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetPackfileForBlob(%x): %s", mac, time.Since(t0))
	}()

	packfile, exists, err := r.state.GetSubpartForBlob(Type, mac)

	return packfile.Packfile, exists, err
}

func (r *Repository) GetObjectContent(obj *objects.Object, start int, maxSize uint32) iter.Seq2[[]byte, error] {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetObjectContent(%x, off=%d): %s", obj.ContentMAC, start, time.Since(t0))
	}()

	return func(yield func([]byte, error) bool) {
		var currPackfile objects.MAC
		var offset, nextOffset uint64
		var leftOver bool
		var currChks []state.Location
		var currMACs []objects.MAC
		var size uint32            // size of the current range.
		var accumulatedSize uint32 // total size we got in this iteration, possibly spanning multiple ranges.

		for i := start; i < len(obj.Chunks); i++ {
			loc, exists, err := r.state.GetSubpartForBlob(resources.RT_CHUNK, obj.Chunks[i].ContentMAC)
			if err != nil {
				yield(nil, err)
				return
			}

			if !exists {
				yield(nil, ErrPackfileNotFound)
				return
			}

			if currPackfile == objects.NilMac {
				currPackfile = loc.Packfile
				offset = loc.Offset
				size = loc.Length
				accumulatedSize += loc.Length
				nextOffset = uint64(loc.Length) + loc.Offset
				leftOver = true
				currChks = append(currChks, loc)
				currMACs = append(currMACs, obj.Chunks[i].ContentMAC)
				continue
			}

			if currPackfile != loc.Packfile || nextOffset != loc.Offset {
				data, err := r.GetPackfileRange(state.Location{Packfile: currPackfile, Offset: offset, Length: size})
				if err != nil {
					yield(nil, err)
					return
				}

				currentOffset := 0
				for i, l := range currChks {
					chunkData := data[currentOffset : currentOffset+int(l.Length)]
					currentOffset += int(l.Length)

					decodedChunk, err := r.decodeBuffer(chunkData, resources.RT_CHUNK, currMACs[i])
					if err != nil {
						if !yield(nil, fmt.Errorf("packfile %x at %d: %w", l.Packfile, l.Offset, err)) {
							return
						}
						continue
					}

					if !yield(decodedChunk, nil) {
						return
					}
				}

				leftOver = true
				currPackfile = loc.Packfile
				offset = loc.Offset
				size = loc.Length
				nextOffset = uint64(loc.Length) + loc.Offset
				currChks = nil
				currChks = append(currChks, loc)
				currMACs = nil
				currMACs = append(currMACs, obj.Chunks[i].ContentMAC)

				// This is inaccurate, as in we already increment the size for
				// the _first_ chunk of the iteration so we are over accounting
				// for one. We have way too many specific cases handled already
				// so we are fine with that little inaccuracy for now.
				accumulatedSize += loc.Length
				if accumulatedSize >= maxSize {
					break
				}

				continue
			}

			// No boundaries crossed before, now check that we are not over the
			// limit caller gave us.
			if accumulatedSize >= maxSize {
				break
			}

			nextOffset = loc.Offset + uint64(loc.Length)
			size += loc.Length
			accumulatedSize += loc.Length

			currChks = append(currChks, loc)
			currMACs = append(currMACs, obj.Chunks[i].ContentMAC)
		}

		if leftOver {
			data, err := r.GetPackfileRange(state.Location{Packfile: currPackfile, Offset: offset, Length: size})
			if err != nil {
				yield(nil, err)
				return
			}

			currentOffset := 0
			for i, l := range currChks {
				chunkData := data[currentOffset : currentOffset+int(l.Length)]
				currentOffset += int(l.Length)

				decodedChunk, err := r.decodeBuffer(chunkData, resources.RT_CHUNK, currMACs[i])
				if err != nil {
					if !yield(nil, fmt.Errorf("packfile %x at %d: %w", l.Packfile, l.Offset, err)) {
						return
					}
					continue
				}

				if !yield(decodedChunk, nil) {
					return
				}
			}
		}

	}
}

func (r *Repository) GetBlob(Type resources.Type, mac objects.MAC) (io.ReadSeeker, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetBlob(%s, %x): %s", Type, mac, time.Since(t0))
	}()

	loc, exists, err := r.state.GetSubpartForBlob(Type, mac)
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, ErrBlobNotFound
	}

	data, err := r.GetPackfileRange(loc)
	if err != nil {
		return nil, err
	}

	decoded, err := r.decodeBuffer(data, Type, mac)
	if err != nil {
		return nil, fmt.Errorf("packfile %x at %d: %w", loc.Packfile, loc.Offset, err)
	}

	return bytes.NewReader(decoded), nil
}

func (r *Repository) GetBlobBytes(Type resources.Type, mac objects.MAC) ([]byte, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetBlobByte(%s, %x): %s", Type, mac, time.Since(t0))
	}()

	rd, err := r.GetBlob(Type, mac)
	if err != nil {
		return nil, err
	}

	return io.ReadAll(rd)
}

func (r *Repository) BlobExists(Type resources.Type, mac objects.MAC) bool {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "BlobExists(%s, %x): %s", Type, mac, time.Since(t0))
	}()

	return r.state.BlobExists(Type, mac)
}

func (r *Repository) ListOrphanBlobs() iter.Seq2[state.DeltaEntry, error] {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "ListSnapshots(): %s", time.Since(t0))
	}()
	return r.state.ListOrphanDeltas()
}

// ListBlobs iterates over the blobs of the given type recorded in the local
// state, with the location of each in its packfile. It only reads the local
// state and never touches the store.
func (r *Repository) ListBlobs(Type resources.Type) iter.Seq2[state.DeltaEntry, error] {
	return r.state.ListObjectsOfType(Type)
}

func (r *Repository) ListSnapshots() iter.Seq2[objects.MAC, error] {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "ListSnapshots(): %s", time.Since(t0))
	}()
	return r.state.ListSnapshots()
}

func (r *Repository) ListPackfiles() iter.Seq2[objects.MAC, error] {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "ListPackfiles(): %s", time.Since(t0))
	}()
	return r.state.ListPackfiles()
}

func (r *Repository) Logger() *logging.Logger {
	return r.AppContext().GetLogger()
}

func (r *Repository) GetLocks(ctx context.Context) ([]objects.MAC, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetLocks(): %s", time.Since(t0))
	}()

	return r.unrollResourceList(ctx, storage.StorageResourceLock)
}

func (r *Repository) GetLock(ctx context.Context, lockID objects.MAC) (io.ReadCloser, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "GetLock(%x): %s", lockID, time.Since(t0))
	}()

	raw, err := r.store.Get(ctx, storage.StorageResourceLock, 0, lockID, nil)
	if err != nil {
		return nil, err
	}

	version, rd, err := storage.Deserialize(r.GetMACHasher(), resources.RT_LOCK, raw)
	if err != nil {
		raw.Close()
		return nil, fmt.Errorf("%w: %w", ErrLockUnreadable, err)
	}

	if !versioning.IsCompatibleWithCurrentVersion(resources.RT_LOCK, version) {
		rd.Close()
		return nil, fmt.Errorf("lock version %q is newer than current version %q",
			version, versioning.GetCurrentVersion(resources.RT_LOCK))
	}

	decoded, err := r.decode(rd)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLockUnreadable, err)
	}
	return decoded, nil
}

func (r *Repository) PutLock(ctx context.Context, lockID objects.MAC, rd io.Reader) (int64, error) {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "PutLock(%x, ...): %s", lockID, time.Since(t0))
	}()

	rd, err := r.encode(rd)
	if err != nil {
		return 0, err
	}

	rd, err = storage.Serialize(r.GetMACHasher(), resources.RT_LOCK, versioning.GetCurrentVersion(resources.RT_LOCK), rd)
	if err != nil {
		return 0, err
	}

	return r.store.Put(ctx, storage.StorageResourceLock, 0, lockID, rd)
}

func (r *Repository) DeleteLock(ctx context.Context, lockID objects.MAC) error {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "DeleteLock(%x, ...): %s", lockID, time.Since(t0))
	}()

	return r.store.Delete(ctx, storage.StorageResourceLock, 0, lockID)
}
