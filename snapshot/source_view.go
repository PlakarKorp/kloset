package snapshot

import (
	"github.com/PlakarKorp/kloset/snapshot/vfs"
)

type SourceView struct {
	snapshot    *Snapshot
	sourceIndex int
	fs          *vfs.Filesystem
}
