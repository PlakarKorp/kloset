package repository

import (
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
)

// WaitDeltaFilter waits for the local blob filter build to end and reports
// whether a filter was built.
func (rw *RepositoryWriter) WaitDeltaFilter() bool {
	<-rw.deltaFilter.built
	return rw.deltaFilter.filter.Load() != nil
}

// DeltaFilterLacks reports whether the local blob filter lets BlobExists skip
// the local state lookup.
func (rw *RepositoryWriter) DeltaFilterLacks(Type resources.Type, mac objects.MAC) bool {
	rw.transactionMtx.RLock()
	defer rw.transactionMtx.RUnlock()
	return rw.deltaFilterLacks(Type, mac)
}
