package snapshot

import (
	"time"

	"github.com/PlakarKorp/kloset/repository"
)

// RepositoryWriter exposes the builder's repository writer, so tests can
// plant blobs before the backup writes them.
func RepositoryWriter(b *Builder) *repository.RepositoryWriter {
	return b.repository
}

// SetSourceRoot overrides the root computed by NewSource, so tests can
// rebuild the layout left by builders that did not clean it.
func SetSourceRoot(s *Source, root string) {
	s.root = root
}

// StartCheckpointFlusherForTest replaces the hourly tick before starting the flusher.
func StartCheckpointFlusherForTest(builder *Builder, ticks <-chan time.Time) {
	builder.flushTick = time.NewTicker(time.Hour)
	builder.flushTick.C = ticks
	go builder.flushDeltaState()
}
