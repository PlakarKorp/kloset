package snapshot_test

import (
	"database/sql"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// A directory that can't be read back from the scanlog fails the backup.
func TestBackupUnreadableScanlogEntry(t *testing.T) {
	for _, merge := range []bool{false, true} {
		t.Run(fmt.Sprintf("merge=%t", merge), func(t *testing.T) {
			repo := ptesting.GenerateRepository(t, nil, nil, nil)
			gen := func(dir string) func(chan<- *connectors.Record) {
				return func(ch chan<- *connectors.Record) {
					ch <- connectors.NewRecord(dir, "", objects.FileInfo{Lname: path.Base(dir), Lmode: os.ModeDir | 0755}, nil, nil)
					ch <- connectors.NewRecord(path.Join(dir, "file"), "", objects.FileInfo{Lname: "file", Lmode: 0644}, nil, func() (io.ReadCloser, error) {
						return io.NopCloser(strings.NewReader("")), nil
					})
				}
			}

			var prev *snapshot.Snapshot
			if merge {
				prev = backupOnce(t, repo, "first", nil, 0, gen("/"))
				defer prev.Close()
			}

			builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "second"})
			require.NoError(t, err)
			defer builder.Close()

			imp, err := ptesting.NewMockImporter(repo.AppContext(), &connectors.Options{}, "mock", map[string]string{"location": "mock://place"})
			require.NoError(t, err)
			imp.(*ptesting.MockImporter).SetGenerator(gen("/new"))
			src, err := snapshot.NewSource(repo.AppContext(), imp)
			require.NoError(t, err)
			src.PreviousSnap = prev

			scanlog := filepath.Join(repo.AppContext().CacheDir, caching.CACHE_VERSION,
				fmt.Sprintf("dbstorer-%x", builder.Header.Identifier), "scanlog")

			// The backup waits for each of its events to be received, so the
			// indexes aren't being built yet on import.done.
			events := repo.AppContext().Events().Listen()
			corrupted := make(chan error, 1)
			go func() {
				for e := range events {
					if e.Type == "snapshot.import.done" {
						corrupted <- corruptSummary(scanlog, "/new/file")
					}
				}
			}()

			err = builder.Backup(src)
			require.NoError(t, <-corrupted)
			require.ErrorContains(t, err, "corrupt")
		})
	}
}

func corruptSummary(scanlog, pathname string) error {
	db, err := sql.Open("sqlite", "file:"+scanlog)
	if err != nil {
		return err
	}
	defer db.Close()

	var found bool
	return db.QueryRow(`UPDATE entries SET summary = x'ff' WHERE path = ? RETURNING true`, pathname).Scan(&found)
}
