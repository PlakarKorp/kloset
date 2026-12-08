package snapshot

import (
	"bytes"
	"iter"
	"strings"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
)

func (sv *SourceView) getidx(name, kind string) (objects.MAC, bool) {
	source := sv.snapshot.Header.GetSource(sv.sourceIndex)
	for i := range source.Indexes {
		if source.Indexes[i].Name == name && source.Indexes[i].Type == kind {
			return source.Indexes[i].Value, true
		}
	}
	return objects.MAC{}, false
}

// Deprecated: this only looks up source 0, use SourceView.ListIndexes
func (snap *Snapshot) ListIndexes() iter.Seq[string] {
	return snap.sourceViews[0].ListIndexes()
}

func (sv *SourceView) ListIndexes() iter.Seq[string] {
	source := sv.snapshot.Header.GetSource(sv.sourceIndex)
	return func(yield func(string) bool) {
		for i := range source.Indexes {
			if !yield(source.Indexes[i].Name) {
				return
			}
		}
	}
}

// ContentTypeIdxRoot lookk up an Index Value with name content-type and kind btree
//
// Deprecated: this only looks up source 0, use SourceView.ContentTypeIdxRoot
func (snap *Snapshot) ContentTypeIdxRoot() (objects.MAC, bool) {
	return snap.sourceViews[0].getidx("content-type", "btree")
}

// ContentTypeIdxRoot lookk up an Index Value with name content-type and kind btree
func (sv *SourceView) ContentTypeIdxRoot() (objects.MAC, bool) {
	return sv.getidx("content-type", "btree")
}

// ContentTypeIdx returns the BTree for the content-type
//
// Deprecated: this only looks up source 0, use SourceView.ContentTypeIdx
func (snap *Snapshot) ContentTypeIdx() (*btree.BTree[string, objects.MAC, objects.MAC], error) {
	return snap.sourceViews[0].ContentTypeIdx()
}

// ContentTypeIdx returns the BTree for the content-type
func (sv *SourceView) ContentTypeIdx() (*btree.BTree[string, objects.MAC, objects.MAC], error) {
	mac, found := sv.ContentTypeIdxRoot()
	if !found {
		return nil, nil
	}

	d, err := sv.snapshot.repository.GetBlobBytes(resources.RT_BTREE_ROOT, mac)
	if err != nil {
		return nil, err
	}

	store := SnapshotStore[string, objects.MAC]{
		blobtype:   resources.RT_BTREE_NODE,
		snapReader: sv.snapshot,
	}
	return btree.Deserialize(bytes.NewReader(d), &store, strings.Compare)
}

// DirPackRoot returns the Index MAC for the dirpack root
//
// Deprecated: this only looks up source 0, use SourceView.DirPackRoot
func (snap *Snapshot) DirPackRoot() (objects.MAC, bool) {
	return snap.sourceViews[0].DirPackRoot()
}

// DirPackRoot returns the Index MAC for the dirpack root
func (sv *SourceView) DirPackRoot() (objects.MAC, bool) {
	return sv.getidx("dirpack", "btree")
}

// DirPack returns the BTree for the dirpack root
//
// Deprecated: this only looks up source 0, use SourceView.DirPack
func (snap *Snapshot) DirPack() (*btree.BTree[string, objects.MAC, objects.MAC], error) {
	return snap.sourceViews[0].DirPack()
}

// DirPack returns the BTree for the dirpack root
func (sv *SourceView) DirPack() (*btree.BTree[string, objects.MAC, objects.MAC], error) {
	mac, found := sv.DirPackRoot()
	if !found {
		return nil, nil
	}

	d, err := sv.snapshot.repository.GetBlobBytes(resources.RT_BTREE_ROOT, mac)
	if err != nil {
		return nil, err
	}

	store := SnapshotStore[string, objects.MAC]{
		blobtype:   resources.RT_BTREE_NODE,
		snapReader: sv.snapshot,
	}
	return btree.Deserialize(bytes.NewReader(d), &store, strings.Compare)
}

// SummaryIdxRoot returns Index MAC Value for index summary of kind btree
//
// Deprecated: this only looks up source 0, use SourceView.SummaryIdxRoot
func (snap *Snapshot) SummaryIdxRoot() (objects.MAC, bool) {
	return snap.sourceViews[0].SummaryIdxRoot()
}

// SummaryIdxRoot returns Index MAC Value for index summary of kind btree
func (sv *SourceView) SummaryIdxRoot() (objects.MAC, bool) {
	return sv.getidx("summary", "btree")
}

// SummaryIdx returns the BTree for index summary of kind btree
//
// Deprecated: this only looks up source 0, use SourceView.SummaryIdx
func (snap *Snapshot) SummaryIdx() (*btree.BTree[string, objects.MAC, objects.MAC], error) {
	return snap.sourceViews[0].SummaryIdx()
}

// SummaryIdx returns the BTree for index summary of kind btree
func (sv *SourceView) SummaryIdx() (*btree.BTree[string, objects.MAC, objects.MAC], error) {
	mac, found := sv.SummaryIdxRoot()
	if !found {
		return nil, nil
	}

	d, err := sv.snapshot.repository.GetBlobBytes(resources.RT_BTREE_ROOT, mac)
	if err != nil {
		return nil, err
	}

	store := SnapshotStore[string, objects.MAC]{
		blobtype:   resources.RT_BTREE_NODE,
		snapReader: sv.snapshot,
	}
	return btree.Deserialize(bytes.NewReader(d), &store, strings.Compare)
}
