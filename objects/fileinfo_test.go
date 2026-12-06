package objects

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNewFileInfo(t *testing.T) {
	mtime := time.Unix(1700000000, 0)
	fi := NewFileInfo("file.txt", 42, 0644, mtime, 1, 2, 3, 4, 5)

	require.Equal(t, "file.txt", fi.Name())
	require.Equal(t, int64(42), fi.Size())
	require.Equal(t, os.FileMode(0644), fi.Mode())
	require.True(t, mtime.Equal(fi.ModTime()))
	require.Equal(t, uint64(1), fi.Dev())
	require.Equal(t, uint64(2), fi.Ino())
	require.Equal(t, uint64(3), fi.Uid())
	require.Equal(t, uint64(4), fi.Gid())
	require.Equal(t, uint16(5), fi.Nlink())
}

func TestFileInfoFromStat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file.txt")
	require.NoError(t, os.WriteFile(path, []byte("hello"), 0600))

	st, err := os.Stat(path)
	require.NoError(t, err)

	fi := FileInfoFromStat(st)
	require.Equal(t, "file.txt", fi.Name())
	require.Equal(t, int64(5), fi.Size())
	require.Equal(t, st.Mode(), fi.Mode())
	require.True(t, st.ModTime().Equal(fi.ModTime()))
}

func TestParseFileInfoSortKeys(t *testing.T) {
	keys, err := ParseFileInfoSortKeys("Name, -Size")
	require.NoError(t, err)
	require.Equal(t, []string{"Name", "-Size"}, keys)

	keys, err = ParseFileInfoSortKeys("")
	require.NoError(t, err)
	require.Empty(t, keys)

	_, err = ParseFileInfoSortKeys("Bogus")
	require.Error(t, err)

	_, err = ParseFileInfoSortKeys("Name,-Name")
	require.Error(t, err)
}

func TestSortFileInfos(t *testing.T) {
	now := time.Now()
	infos := []FileInfo{
		NewFileInfo("b", 1, 0644, now, 0, 0, 0, 0, 1),
		NewFileInfo("a", 1, 0644, now, 0, 0, 0, 0, 1),
		NewFileInfo("c", 9, 0644, now, 0, 0, 0, 0, 1),
	}

	require.NoError(t, SortFileInfos(infos, []string{"-Size", "Name"}))
	require.Equal(t, []string{"c", "a", "b"}, []string{infos[0].Name(), infos[1].Name(), infos[2].Name()})
}
