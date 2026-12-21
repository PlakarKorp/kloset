package repository

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/packfile"
	"github.com/PlakarKorp/kloset/repository/packer"
	"github.com/PlakarKorp/kloset/repository/state"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
)

type RepositoryWriter struct {
	*Repository

	transactionMtx sync.RWMutex
	deltaState     map[objects.MAC]*state.State
	deltaFilter    *rwDeltaFilter

	PackerManager  packer.PackerManagerInt
	currentStateID objects.MAC
}

// Set of bloom filters used to let the repository writer skip expensive
// local state lookups for blobs that are definitely not in it.  See
// deltaFilterLacks() below.
//
// `filter' is built from the preexisting states.
// `retired' are ScanCache's previous filters, retired at each checkpoint.
type rwDeltaFilter struct {
	filter  atomic.Pointer[caching.BlobFilter] // initial local state
	retired []*caching.BlobFilter              // written deltas
	stop    context.CancelFunc
	built   chan struct{}
}

type RepositoryType int

const (
	DefaultType RepositoryType = iota
	PtarType                   = iota
)

// If packfileTmpDir is empty, we default to memory based packfiles. It's an
// upper layer responsibility to provide a sane default for this.
func (r *Repository) newRepositoryWriter(cache *caching.ScanCache, id objects.MAC, typ RepositoryType, packfileTmpDir string) *RepositoryWriter {
	t0 := time.Now()
	defer func() {
		r.Logger().Trace("repository", "NewRepositoryWriter(): %s", time.Since(t0))
	}()

	rw := RepositoryWriter{
		Repository: r,

		deltaState:     make(map[objects.MAC]*state.State),
		currentStateID: id,
	}
	rw.deltaState[rw.currentStateID] = r.state.Derive(cache)

	switch typ {
	case PtarType:
		rw.PackerManager, _ = packer.NewPlatarPackerManager(rw.AppContext(), &rw.configuration, rw.encode, rw.GetMACHasher, rw.PutPtarPackfile)
	default:
		if packfileTmpDir == "" {
			rw.PackerManager = packer.NewSeqPackerManager(rw.AppContext(), &rw.configuration, rw.encode, packfile.NewPackfileInMemory, rw.GetMACHasher, rw.PutPackfile)
		} else {
			ondiskPackfileCtor := func(hf packfile.HashFactory) (packfile.Packfile, error) {
				return packfile.NewPackfileOnDisk(packfileTmpDir, hf)
			}

			rw.PackerManager = packer.NewSeqPackerManager(rw.AppContext(), &rw.configuration, rw.encode, ondiskPackfileCtor, rw.GetMACHasher, rw.PutPackfile)
		}
	}

	// XXX: Better placement for this
	go rw.PackerManager.Run()

	// Create and populate the initial filter in the background as loading
	// many entries from the local database could be quite expensive.
	ctx, cancel := context.WithCancel(rw.AppContext())
	rw.deltaFilter = &rwDeltaFilter{
		stop:  cancel,
		built: make(chan struct{}),
	}
	go rw.populateDeltaFilter(ctx)

	return &rw
}

func (rw *RepositoryWriter) RotateTransaction(newCache *caching.ScanCache, oldStateID, newStateID objects.MAC) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "FlushTransaction(): %s", time.Since(t0))
	}()

	rw.transactionMtx.Lock()
	oldState := rw.deltaState[oldStateID]
	rw.deltaState[newStateID] = rw.state.Derive(newCache)
	rw.currentStateID = newStateID
	rw.transactionMtx.Unlock()

	return rw.internalCommit(oldState, oldStateID)
}

func (rw *RepositoryWriter) RemoveTransaction(stateID objects.MAC) {
	rw.transactionMtx.Lock()
	// Keep answering for the deltas of `ds' merged into the local state
	// after every checkpoint.
	if ds, ok := rw.deltaState[stateID]; ok {
		rw.deltaFilter.retired = append(rw.deltaFilter.retired, ds.DeltaFilter())
	}
	delete(rw.deltaState, stateID)
	rw.transactionMtx.Unlock()
}

func (rw *RepositoryWriter) CommitTransaction(oldStateID objects.MAC) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repository", "CommitTransaction(): %s", time.Since(t0))
	}()

	// Do not leave the population running past the commit.
	rw.deltaFilter.stop()
	<-rw.deltaFilter.built

	err := rw.internalCommit(rw.deltaState[oldStateID], oldStateID)
	rw.transactionMtx.Lock()
	rw.deltaState = nil
	rw.deltaFilter = nil
	rw.currentStateID = objects.NilMac
	rw.transactionMtx.Unlock()

	return err
}

func (rw *RepositoryWriter) MergeLocalStateWith(stateID objects.MAC, oldCache *caching.ScanCache) error {
	return rw.state.MergeStateFromCache(stateID, oldCache)
}

func (rw *RepositoryWriter) internalCommit(state *state.State, id objects.MAC) error {
	pr, pw := io.Pipe()

	/* By using a pipe and a goroutine we bound the max size in memory. */
	go func() {
		defer pw.Close()

		if err := state.SerializeToStream(pw); err != nil {
			pw.CloseWithError(err)
		}
	}()

	return rw.PutState(id, pr)
}

// MUST be called with `rw.transactionMtx` at least read locked.
func (rw *RepositoryWriter) currentDeltaState() *state.State {
	// XXX: Do we want debug assertions here?
	return rw.deltaState[rw.currentStateID]
}

func (rw *RepositoryWriter) BlobExists(Type resources.Type, mac objects.MAC) bool {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "BlobExists(%s, %x): %s", Type, mac, time.Since(t0))
	}()

	ok, _ := rw.PackerManager.Exists(Type, mac)
	if ok {
		return true
	}

	rw.transactionMtx.RLock()
	for _, ds := range rw.deltaState {
		if ds.BlobExists(Type, mac) {
			rw.transactionMtx.RUnlock()
			return true
		}
	}
	lacks := rw.deltaFilterLacks(Type, mac)
	rw.transactionMtx.RUnlock()
	if lacks {
		return false
	}

	return rw.state.BlobExists(Type, mac)
}

func (rw *RepositoryWriter) PutBlobIfNotExistsWithHint(hint int, Type resources.Type, mac objects.MAC, data []byte, hot bool) error {
	if rw.BlobExists(Type, mac) {
		return nil
	}
	return rw.PutBlobWithHint(hint, Type, mac, data, hot)
}

func (rw *RepositoryWriter) PutBlobWithHint(hint int, Type resources.Type, mac objects.MAC, data []byte, hot bool) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "PutBlobWithHint(%d, %s, %x): %s", hint, Type, mac, time.Since(t0))
	}()

	if ok, err := rw.PackerManager.InsertIfNotPresent(Type, mac); err != nil {
		return err
	} else if ok {
		return nil
	}

	return rw.PackerManager.Put(hint, Type, mac, data, hot)
}

func (rw *RepositoryWriter) PutBlobIfNotExists(Type resources.Type, mac objects.MAC, data []byte, hot bool) error {
	if rw.BlobExists(Type, mac) {
		return nil
	}
	return rw.PutBlob(Type, mac, data, hot)
}

func (rw *RepositoryWriter) PutBlob(Type resources.Type, mac objects.MAC, data []byte, hot bool) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "PutBlob(%s, %x): %s", Type, mac, time.Since(t0))
	}()

	if ok, err := rw.PackerManager.InsertIfNotPresent(Type, mac); err != nil {
		return err
	} else if ok {
		return nil
	}

	return rw.PackerManager.Put(-1, Type, mac, data, hot)
}

// State manipulation function.
func (rw *RepositoryWriter) DeleteStateResource(Type resources.Type, mac objects.MAC) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "DeleteStateResource(%s, %x): %s", Type.String(), mac, time.Since(t0))
	}()

	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()
	return rw.currentDeltaState().ColourResource(Type, mac)
}

func (rw *RepositoryWriter) RemovePackfile(packfileMAC objects.MAC) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "RemovePackfile(%x): %s", packfileMAC, time.Since(t0))
	}()

	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()
	return rw.currentDeltaState().DelPackfile(packfileMAC)
}

func (rw *RepositoryWriter) UncolourPackfile(packfileMAC objects.MAC) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "UncolourPackfile(%x): %s", packfileMAC, time.Since(t0))
	}()

	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()
	return rw.currentDeltaState().DelColouredResource(resources.RT_PACKFILE, packfileMAC)
}

func (rw *RepositoryWriter) RemoveBlob(Type resources.Type, mac, packfileMAC objects.MAC) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "RemoveBlob(%s, %x, %x): %s", Type, mac, packfileMAC, time.Since(t0))
	}()

	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()
	return rw.currentDeltaState().DelDelta(Type, mac, packfileMAC)
}

func (rw *RepositoryWriter) PutPackfile(pfile packfile.Packfile) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repositorywriter", "PutPackfile(%x): %s", rw.currentStateID, time.Since(t0))
	}()

	serializedPackfile, mac, err := pfile.Serialize(rw.encode)
	if err != nil {
		return err
	}

	rd, err := storage.Serialize(rw.GetMACHasher(), resources.RT_PACKFILE, versioning.GetCurrentVersion(resources.RT_PACKFILE), serializedPackfile)
	if err != nil {
		return err
	}

	var ctx context.Context = rw.appContext
	var flag integration.StorageFlag
	if pfile.Hot() {
		flag = storage.StorageHot
	}

	span := rw.ioStats.GetWriteSpan()
	putStart := time.Now()
	nbytes, err := rw.store.Put(ctx, storage.StorageResourcePackfile, flag, mac, rd)

	span.Add(nbytes)
	if err != nil {
		return err
	}

	rw.ioStats.Write.ObserveLatency(time.Since(putStart))

	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()

	db := rw.currentDeltaState().NewBatch()

	for _, blob := range pfile.Entries() {
		delta := &state.DeltaEntry{
			Type:    blob.Type,
			Version: blob.Version,
			Blob:    blob.MAC,
			Location: state.Location{
				Packfile: mac,
				Offset:   blob.Offset,
				Length:   blob.Length,
			},
		}

		serialized := delta.ToBytes()
		if err := db.PutDelta(delta.Type, delta.Blob, delta.Location.Packfile, serialized); err != nil {
			return err
		}

	}

	db.Commit()

	return rw.currentDeltaState().PutPackfile(rw.currentStateID, mac)
}

func (rw *RepositoryWriter) PutPtarPackfile(packfile *packer.PackWriter) error {
	t0 := time.Now()
	defer func() {
		rw.Logger().Trace("repository", "PutPtarPackfile(%x): %s", rw.currentStateID, time.Since(t0))
	}()

	mac := objects.RandomMAC()

	// This is impossible with this format, the mac of the packfile has to be random. Shouldn't be a problem.
	//	mac := rw.ComputeMAC(serializedPackfile)

	rd, err := storage.Serialize(rw.GetMACHasher(), resources.RT_PACKFILE, versioning.GetCurrentVersion(resources.RT_PACKFILE), packfile.Reader)
	if err != nil {
		return err
	}

	span := rw.ioStats.GetWriteSpan()
	nbytes, err := rw.store.Put(rw.appContext, storage.StorageResourcePackfile, 0, mac, rd)
	span.Add(nbytes)
	if err != nil {
		return err
	}

	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()
	for blobData := range packfile.Index.GetIndexesBlob() {
		blob, err := packer.NewBlobFromBytes(blobData)
		if err != nil {
			return err
		}

		delta := &state.DeltaEntry{
			Type:    blob.Type,
			Version: blob.Version,
			Blob:    blob.MAC,
			Location: state.Location{
				Packfile: mac,
				Offset:   blob.Offset,
				Length:   blob.Length,
			},
		}

		if err := rw.currentDeltaState().PutDelta(delta); err != nil {
			return err
		}
	}

	return rw.currentDeltaState().PutPackfile(rw.currentStateID, mac)
}

// Populate filter from the local state
func (rw *RepositoryWriter) populateDeltaFilter(ctx context.Context) {
	df := rw.deltaFilter
	defer close(df.built)

	t0 := time.Now()
	f, err := rw.state.BuildDeltaFilter(ctx)
	if err != nil {
		rw.Logger().Trace("repositorywriter", "local delta filter not built: %v", err)
		return
	}
	df.filter.Store(f)
	rw.Logger().Trace("repositorywriter", "local delta filter: %d deltas, %d bits, %s", f.Count(), f.Bits(), time.Since(t0))
}

// Report whether the blob is definitely not in the local state.
//
// MUST be called with transactionMtx held.
func (rw *RepositoryWriter) deltaFilterLacks(Type resources.Type, mac objects.MAC) bool {
	df := rw.deltaFilter
	if df == nil {
		return false
	}
	filter := df.filter.Load()
	if filter == nil || filter.MayContain(Type, mac) {
		return false
	}
	for _, rf := range df.retired {
		if rf.MayContain(Type, mac) {
			return false
		}
	}
	return true
}
