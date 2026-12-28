package snapshot

import (
	"fmt"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot/header"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
)

type SourceView struct {
	snapshot    *Snapshot
	sourceIndex int
	fs          *vfs.Filesystem
}

func (sv *SourceView) ListPackfiles(yield func(objects.MAC, error) bool) bool {
	if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_VFS_BTREE, sv.snapshot.Header.Sources[sv.sourceIndex].VFS.Root)) {
		return false
	}
	pvfs, err := sv.Filesystem()
	if err != nil {
		return yield(objects.MAC{}, fmt.Errorf("Could not get fs for source %d, %w", sv.sourceIndex, err))
	}
	var macs []repository.BlobReq
	/* Iterate over all the VFS, resolving both Nodes and actual VFS entries. */
	fsIter := pvfs.IterNodes()
	for fsIter.Next() {
		macNode, node := fsIter.Current()
		if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_VFS_NODE, macNode)) {
			return false
		}

		for i, entry := range node.Values {
			if !yield(getPackfileForBlobWithErrorWithKey(sv.snapshot, node.Keys[i], resources.RT_VFS_ENTRY, entry)) {
				return false
			}

			macs = append(macs, repository.BlobReq{
				Type: resources.RT_VFS_ENTRY,
				MAC:  entry,
			})

			if len(macs) >= batchSizeListPackfiles {
				if !sv.snapshot.batchVfsEntries(macs, yield) {
					return false
				}

				macs = macs[:0]
			}
		}
	}

	if err := fsIter.Err(); err != nil {
		if !yield(objects.MAC{}, fmt.Errorf("failed to walk the vfs: %w", err)) {
			return false
		}
	}

	// Flush the remaining entries.
	if !sv.snapshot.batchVfsEntries(macs, yield) {
		return false
	}

	if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_ERROR_BTREE, sv.snapshot.Header.Sources[sv.sourceIndex].VFS.Errors)) {
		return false
	}

	errIter := pvfs.IterErrorNodes()
	for errIter.Next() {
		macNode, node := errIter.Current()
		if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_ERROR_NODE, macNode)) {
			return false
		}

		for _, error := range node.Values {
			if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_ERROR_ENTRY, error)) {
				return false
			}
		}
	}

	if err := errIter.Err(); err != nil {
		if !yield(objects.MAC{}, fmt.Errorf("failed to walk the error tree: %w", err)) {
			return false
		}
	}

	if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_XATTR_BTREE, sv.snapshot.Header.Sources[sv.sourceIndex].VFS.Xattrs)) {
		return false
	}
	macs = macs[:0]
	xattrIter := pvfs.XattrNodes()
	for xattrIter.Next() {
		mac, node := xattrIter.Current()
		if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_XATTR_NODE, mac)) {
			return false
		}

		for _, entry := range node.Values {
			if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_XATTR_ENTRY, entry)) {
				return false
			}

			macs = append(macs, repository.BlobReq{
				Type: resources.RT_XATTR_ENTRY,
				MAC:  entry,
			})

			if len(macs) >= batchSizeListPackfiles {
				if !sv.snapshot.batchVfsEntries(macs, yield) {
					return false
				}

				macs = macs[:0]
			}
		}
	}

	if err := xattrIter.Err(); err != nil {
		if !yield(objects.MAC{}, fmt.Errorf("failed to walk the xattr tree: %w", err)) {
			return false
		}
	}

	if !sv.snapshot.batchVfsEntries(macs, yield) {
		return false
	}

	tree, err := sv.ContentTypeIdx()
	if err != nil {
		if !yield(objects.MAC{}, fmt.Errorf("Failed to deserialize root entry %s", err)) {
			return false
		}
	}

	if tree != nil {
		// We know it exists at this point so no need to check for found
		ctRoot, _ := sv.ContentTypeIdxRoot()
		if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_BTREE_ROOT, ctRoot)) {
			return false
		}

		indexIter := tree.IterDFS()
		for indexIter.Next() {
			mac, _ := indexIter.Current()
			if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_BTREE_NODE, mac)) {
				return false
			}
		}

		if err := indexIter.Err(); err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to walk the content-type tree: %w", err)) {
				return false
			}
		}
	}

	dirpack, err := sv.DirPack()
	if err != nil {
		if !yield(objects.MAC{}, fmt.Errorf("Failed to deserialize root entry %s", err)) {
			return false
		}
	}

	macs = macs[:0]
	if dirpack != nil {
		dirpackRoot, _ := sv.DirPackRoot()
		if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_BTREE_ROOT, dirpackRoot)) {
			return false
		}

		indexIter := dirpack.IterDFS()
		for indexIter.Next() {
			mac, node := indexIter.Current()
			if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_BTREE_NODE, mac)) {
				return false
			}

			for _, dirpackObject := range node.Values {
				if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_OBJECT, dirpackObject)) {
					return false
				}

				macs = append(macs, repository.BlobReq{
					Type: resources.RT_OBJECT,
					MAC:  dirpackObject,
				})

				if len(macs) >= batchSizeListPackfiles {
					if !sv.snapshot.batchObjectEntries(macs, yield) {
						return false
					}
					macs = macs[:0]
				}
			}
		}

		if err := indexIter.Err(); err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to walk the dirpack tree: %w", err)) {
				return false
			}
		}
	}

	if !sv.snapshot.batchObjectEntries(macs, yield) {
		return false
	}

	summary, err := sv.SummaryIdx()
	if err != nil {
		if !yield(objects.MAC{}, fmt.Errorf("Failed to deserialize root entry %s", err)) {
			return false
		}
	}

	if summary != nil {
		summaryRoot, _ := sv.SummaryIdxRoot()
		if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_BTREE_ROOT, summaryRoot)) {
			return false
		}

		indexIter := summary.IterDFS()
		for indexIter.Next() {
			mac, node := indexIter.Current()
			if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_BTREE_NODE, mac)) {
				return false
			}

			for _, summaryItem := range node.Values {
				if !yield(getPackfileForBlobWithError(sv.snapshot, resources.RT_VFS_SUMMARY, summaryItem)) {
					return false
				}
			}
		}

		if err := indexIter.Err(); err != nil {
			if !yield(objects.MAC{}, fmt.Errorf("failed to walk the summary tree: %w", err)) {
				return false
			}
		}
	}
	return true
}

func (sv *SourceView) Summary() vfs.Summary {
	return sv.snapshot.Header.GetSource(sv.sourceIndex).Summary
}

func (sv *SourceView) SummaryFor(vfsEntry *vfs.Entry) (*vfs.Summary, error) {
	if vfsEntry.Summary != nil {
		return vfsEntry.Summary, nil
	}

	if !vfsEntry.IsDir() {
		return nil, fmt.Errorf("%s: not a directory", vfsEntry.Path())
	}

	tree, err := sv.SummaryIdx()
	if err != nil {
		return nil, err
	}

	key, found, err := tree.Find(vfsEntry.Path())
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("no summary for %s in source %d", vfsEntry.Path(), sv.sourceIndex)
	}

	serializedSummary, err := sv.snapshot.repository.GetBlobBytes(resources.RT_VFS_SUMMARY, key)
	if err != nil {
		return nil, err
	}

	return vfs.SummaryFromBytes(serializedSummary)
}

func (sv *SourceView) LogicalSize() int64 {
	return int64(sv.Summary().Directory.Size + sv.Summary().Below.Size)
}

func (sv *SourceView) Index() int {
	return sv.sourceIndex
}

func (sv *SourceView) Header() header.Source {
	return *sv.snapshot.Header.GetSource(sv.sourceIndex)
}
