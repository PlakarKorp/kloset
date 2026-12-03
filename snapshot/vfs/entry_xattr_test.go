package vfs_test

import (
	"os"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"github.com/stretchr/testify/require"
)

// NewEntry stores the xattr names sorted, but must not sort the record's own
// slice: the importer still owns it (the fs importer ranges over it after
// sending the record to emit the xattr records).
func TestNewEntryDoesNotMutateRecordXattrs(t *testing.T) {
	xattrs := []string{"user.zeta", "user.alpha", "user.mid"}
	record := connectors.NewRecord("/d/f", "", objects.FileInfo{Lname: "f", Lmode: 0644}, xattrs, nil)

	e := vfs.NewEntry("/d", record)

	require.Equal(t, []string{"user.alpha", "user.mid", "user.zeta"}, e.ExtendedAttributes)
	require.Equal(t, []string{"user.zeta", "user.alpha", "user.mid"}, xattrs, "record slice must be left untouched")
}

func TestNewEntryNoXattrs(t *testing.T) {
	record := connectors.NewRecord("/d", "", objects.FileInfo{Lname: "d", Lmode: os.ModeDir | 0755}, nil, nil)

	e := vfs.NewEntry("/", record)

	require.Empty(t, e.ExtendedAttributes)
}
