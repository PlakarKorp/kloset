package sqlite_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/PlakarKorp/kloset/caching/sqlite"
	"github.com/stretchr/testify/require"
)

var badSchema = []string{`CREATE TABLE oops (`}

func TestNewInvalidSchema(t *testing.T) {
	t.Run("in-memory", func(t *testing.T) {
		_, err := sqlite.New("", ":memory:", &sqlite.Options{Schema: badSchema})
		require.ErrorContains(t, err, "schema init")
	})

	t.Run("read-write", func(t *testing.T) {
		_, err := sqlite.New(t.TempDir(), "test.db", &sqlite.Options{Schema: badSchema})
		require.ErrorContains(t, err, "schema init")
	})

	t.Run("read-only missing file", func(t *testing.T) {
		_, err := sqlite.New(t.TempDir(), "test.db", &sqlite.Options{ReadOnly: true, Schema: badSchema})
		require.ErrorContains(t, err, "schema init")
	})
}

func TestNewDirIsAFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0600))

	_, err := sqlite.New(file, "test.db", nil)
	require.Error(t, err)
}

// A read-only cache must refuse writes.
func TestNewReadOnlyRejectsWrites(t *testing.T) {
	dir := t.TempDir()
	db, err := sqlite.New(dir, "test.db", &sqlite.Options{ReadOnly: true, Schema: []string{`CREATE TABLE IF NOT EXISTS foo (bar INTEGER);`}})
	require.NoError(t, err)
	defer db.Close()

	_, err = db.Exec(`INSERT INTO foo(bar) VALUES(1)`)
	require.Error(t, err)
}
