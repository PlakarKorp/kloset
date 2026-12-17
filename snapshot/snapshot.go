package snapshot

import (
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/events"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot/header"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"github.com/google/uuid"
)

var (
	ErrNotFound = errors.New("snapshot not found")
)

type Snapshot struct {
	repository *repository.Repository
	checkCache *caching.CheckCache

	sourceViews []*SourceView

	Header *header.Header
}

func (snap *Snapshot) Emitter(workflow string) *events.Emitter {
	return snap.AppContext().Events().NewSnapshotEmitter(snap.repository.Configuration().RepositoryID, snap.Header.Identifier, workflow)
}

func LogicalSize(repo *repository.Repository) (int, int64, error) {
	nSnapshots := 0
	totalSize := int64(0)
	for snapshotID, err := range repo.ListSnapshots() {
		if err != nil {
			repo.Logger().Error("failed to list snapshot %s", err)
			continue
		}

		snap, err := Load(repo, snapshotID)
		if err != nil {
			repo.Logger().Error("failed to load snapshot %s", err)
			continue
		}
		nSnapshots++
		for _, sv := range snap.sourceViews {
			totalSize += int64(sv.LogicalSize())
		}
		snap.Close()
	}

	return nSnapshots, totalSize, nil
}

func Load(repo *repository.Repository, Identifier objects.MAC) (*Snapshot, error) {
	hdr, _, err := GetSnapshot(repo, Identifier)
	if err != nil {
		return nil, err
	}

	snapshot := &Snapshot{
		sourceViews: make([]*SourceView, len(hdr.Sources)),
		repository:  repo,
		Header:      hdr,
	}
	for i := range hdr.Sources {
		snapshot.sourceViews[i] = &SourceView{snapshot: snapshot, sourceIndex: i}
	}

	repo.Logger().Trace("snapshot", "%x: Load()", snapshot.Header.GetIndexShortID())
	return snapshot, nil
}

func (snap *Snapshot) Close() error {
	snap.Logger().Trace("snapshot", "%x: Close(): %x", snap.Header.Identifier, snap.Header.GetIndexShortID())
	return nil
}

func (snap *Snapshot) AppContext() *kcontext.KContext {
	return snap.repository.AppContext()
}

func GetSnapshot(repo *repository.Repository, Identifier objects.MAC) (*header.Header, bool, error) {
	repo.Logger().Trace("snapshot", "repository.GetSnapshot(%x)", Identifier)

	// Try to get snapshot from cache first
	cache, err := repo.AppContext().GetCache().Repository(repo.Configuration().RepositoryID)
	if err == nil {
		if snapshotBytes, err := cache.GetSnapshot(Identifier); err == nil {
			if snapshotBytes != nil {
				hdr, err := header.NewFromBytes(snapshotBytes)
				if err == nil && hdr.Identifier == Identifier {
					return hdr, true, nil
				}
				// undecodable or another snapshot's header: drop it, ask the store
				_ = cache.DelSnapshot(Identifier)
			}
		}
	}

	rd, err := repo.GetBlob(resources.RT_SNAPSHOT, Identifier)
	if err != nil {
		if errors.Is(err, repository.ErrBlobNotFound) {
			err = ErrNotFound
		}
		return nil, false, err
	}

	buffer, err := io.ReadAll(rd)
	if err != nil {
		return nil, false, err
	}

	hdr, err := header.NewFromBytes(buffer)
	if err != nil {
		return nil, false, err
	}

	// headers are stored under the snapshot identifier, not under their own
	// MAC: the repository cannot tell one moved into another's slot
	if hdr.Identifier != Identifier {
		return nil, false, fmt.Errorf("snapshot %x holds the header of snapshot %x: %w", Identifier, hdr.Identifier, repository.ErrBlobCorrupted)
	}

	if cache != nil {
		_ = cache.PutSnapshot(Identifier, buffer) // optionally handle/log error
	}

	return hdr, false, nil
}

func (snap *Snapshot) LookupObject(mac objects.MAC) (*objects.Object, error) {
	buffer, err := snap.repository.GetBlobBytes(resources.RT_OBJECT, mac)
	if err != nil {
		return nil, err
	}
	return objects.NewObjectFromBytes(buffer)
}

func getPackfileForBlobWithError(snap *Snapshot, res resources.Type, mac objects.MAC) (objects.MAC, error) {
	packfile, exists, err := snap.repository.GetPackfileForBlob(res, mac)
	if err != nil {
		return objects.MAC{}, fmt.Errorf("Error %s while trying to locate packfile for blob %x of type %s", err, mac, res)
	} else if !exists {
		return objects.MAC{}, fmt.Errorf("Could not find packfile for blob %x of type %s", mac, res)
	} else {
		return packfile, nil
	}
}

func getPackfileForBlobWithErrorWithKey(snap *Snapshot, at string, res resources.Type, mac objects.MAC) (objects.MAC, error) {
	packfile, exists, err := snap.repository.GetPackfileForBlob(res, mac)
	if err != nil {
		return objects.MAC{}, fmt.Errorf("Error %s while trying to locate packfile for blob %x of type %s for key %s", err, mac, res, at)
	} else if !exists {
		return objects.MAC{}, fmt.Errorf("Could not find packfile for blob %x of type %s for key %s", mac, res, at)
	} else {
		return packfile, nil
	}
}

const batchSizeListPackfiles = 1024

// Lists the packfile reachable from the snapshot (not deduplicated).
// The loop doesn't abort on a failure, as a best effort listing, it's the
// responsability of the caller to interrupt the iteration.
func (snap *Snapshot) ListPackfiles() (iter.Seq2[objects.MAC, error], error) {
	// Sanity check, first let's verify that we know about everything in this
	// snapshot otherwise we abort.
	expected := []string{"content-type", "dirpack", "summary"}
	for i, sv := range snap.sourceViews {
		for idx := range sv.ListIndexes() {
			if !slices.Contains(expected, idx) {
				return nil, fmt.Errorf("source %d: unexpected index %s, snapshot might have been created with a more recent version.", i, idx)
			}
		}
	}
	return func(yield func(objects.MAC, error) bool) {
		if !yield(getPackfileForBlobWithError(snap, resources.RT_SNAPSHOT, snap.Header.Identifier)) {
			return
		}

		if snap.Header.Identity.Identifier != uuid.Nil {
			if !yield(getPackfileForBlobWithError(snap, resources.RT_SIGNATURE, snap.Header.Identifier)) {
				return
			}
		}

		for _, sourceView := range snap.sourceViews {
			if !sourceView.ListPackfiles(yield) {
				return
			}
		}
	}, nil
}

// entryObject returns the object a vfs or xattr entry points to, the zero
// MAC if none.
func entryObject(b repository.BlobResp) (objects.MAC, error) {
	if b.Type == resources.RT_XATTR_ENTRY {
		xattr, err := vfs.XattrFromBytes(b.Data)
		if err != nil {
			return objects.MAC{}, err
		}
		return xattr.Object, nil
	}

	vfsEntry, err := vfs.EntryFromBytes(b.Data)
	if err != nil {
		return objects.MAC{}, err
	}
	return vfsEntry.Object, nil
}

// Looks up a batch of vfs or xattr entries, then batch lookup their objects
// if any. Returns false on iteration stop.
func (snap *Snapshot) batchVfsEntries(macs []repository.BlobReq, yield func(objects.MAC, error) bool) bool {
	var objectMacs []repository.BlobReq
	for b, err := range snap.repository.GetBlobs(snap.AppContext(), macs, nil) {
		kind := "vfs"
		if b.Type == resources.RT_XATTR_ENTRY {
			kind = "xattr"
		}

		if err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to resolve %s entry %x: %w", kind, b.MAC, err)) {
				return false
			}

			continue
		}

		object, err := entryObject(b)
		if err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to decode %s entry %x: %w", kind, b.MAC, err)) {
				return false
			}

			continue
		}

		if object != (objects.MAC{}) {
			objectMacs = append(objectMacs, repository.BlobReq{
				Type: resources.RT_OBJECT,
				MAC:  object,
			})

			if !yield(getPackfileForBlobWithError(snap, resources.RT_OBJECT, object)) {
				return false
			}
		}
	}

	if err := snap.AppContext().Err(); err != nil {
		yield(objects.MAC{}, err)
		return false
	}

	return snap.batchObjectEntries(objectMacs, yield)
}

func (snap *Snapshot) batchObjectEntries(macs []repository.BlobReq, yield func(objects.MAC, error) bool) bool {
	for b, err := range snap.repository.GetBlobs(snap.AppContext(), macs, nil) {
		if err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to resolve object %x: %w", b.MAC, err)) {
				return false
			}

			continue
		}

		object, err := objects.NewObjectFromBytes(b.Data)
		if err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to decode object %x: %w", b.MAC, err)) {
				return false
			}

			continue
		}

		for _, chunk := range object.Chunks {
			if !yield(getPackfileForBlobWithError(snap, resources.RT_CHUNK, chunk.ContentMAC)) {
				return false
			}
		}
	}

	if err := snap.AppContext().Err(); err != nil {
		yield(objects.MAC{}, err)
		return false
	}

	return true
}

func (snap *Snapshot) SourceViews() []*SourceView {
	return slices.Clone(snap.sourceViews)
}

func (snap *Snapshot) Logger() *logging.Logger {
	return snap.AppContext().GetLogger()
}

func (snap *Snapshot) SetCheckCache(cache *caching.CheckCache) {
	snap.checkCache = cache
}
