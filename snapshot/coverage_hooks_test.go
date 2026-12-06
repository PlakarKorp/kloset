package snapshot

import (
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
)

// CovRepositoryWriter exposes the builder's repository writer, so tests can
// plant blobs (e.g. a tampered chunk) before the backup writes them.
func CovRepositoryWriter(b *Builder) *repository.RepositoryWriter {
	return b.repository
}

// CovCheckObject runs the object-level check on the object at mac, as Check
// does for a regular file pointing to it.
func CovCheckObject(snap *Snapshot, mac objects.MAC, fast bool) error {
	emitter := snap.Emitter("check")
	defer emitter.Close()
	return checkObject(snap, &vfs.Entry{Object: mac}, fast, &checkContext{emitter: emitter})
}
