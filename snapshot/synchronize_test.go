package snapshot_test

import (
	"io"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// TestSynchronize copies a snapshot from a source repository into a destination
// repository.  This exercises Synchronize and, transitively, every method on
// the unexported syncImporter type (Origin/Type/Root/Flags/Ping/Close/Import).
func TestSynchronize(t *testing.T) {
	srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)

	srcSnap := ptesting.GenerateSnapshot(t, srcRepo, []ptesting.MockFile{
		ptesting.NewMockDir("docs"),
		ptesting.NewMockFile("docs/readme.txt", 0644, "sync me"),
		ptesting.NewMockFile("docs/notes.txt", 0644, "and me too"),
	})
	defer srcSnap.Close()

	dstBuilder, err := snapshot.Create(dstRepo, repository.DefaultType, "", srcSnap.Header.Identifier, &snapshot.BuilderOptions{
		Name: "sync-test",
	})
	require.NoError(t, err)
	require.NotNil(t, dstBuilder)

	require.NoError(t, srcSnap.Synchronize(dstBuilder))
	require.NoError(t, dstBuilder.Close())
	require.NoError(t, dstBuilder.Repository().RebuildState())

	syncedID := dstBuilder.Header.Identifier
	synced, err := snapshot.Load(dstRepo, syncedID)
	require.NoError(t, err)
	defer synced.Close()

	fs, err := synced.Filesystem()
	require.NoError(t, err)

	var hasReadme, hasNotes bool
	for p, err := range fs.Pathnames() {
		require.NoError(t, err)
		if strings.HasSuffix(p, "readme.txt") {
			hasReadme = true
		}
		if strings.HasSuffix(p, "notes.txt") {
			hasNotes = true
		}
	}
	require.True(t, hasReadme, "readme.txt missing from synchronized snapshot")
	require.True(t, hasNotes, "notes.txt missing from synchronized snapshot")
}

// TestSynchronizeNoCommit covers the NoCommit branch of Synchronize, where the
// destination builder is told not to commit and Synchronize falls back to
// PutSnapshot.
func TestSynchronizeNoCommit(t *testing.T) {
	srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)

	srcSnap := ptesting.GenerateSnapshot(t, srcRepo, []ptesting.MockFile{
		ptesting.NewMockFile("hello.txt", 0644, "world"),
	})
	defer srcSnap.Close()

	dstBuilder, err := snapshot.Create(dstRepo, repository.DefaultType, "", srcSnap.Header.Identifier, &snapshot.BuilderOptions{
		Name:     "sync-nocommit",
		NoCommit: true,
	})
	require.NoError(t, err)
	require.NotNil(t, dstBuilder)
	defer dstBuilder.Close()

	require.NoError(t, srcSnap.Synchronize(dstBuilder))
}

// TestSynchronizeRich synchronizes a source snapshot that carries xattrs and a
// recorded error, exercising the xattr/error loops of syncImporter.Import and
// Filesystem.ResolveXattr.
func TestSynchronizeRich(t *testing.T) {
	srcSnap := generateRichBackup(t)
	defer srcSnap.Close()

	dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	dstBuilder, err := snapshot.Create(dstRepo, repository.DefaultType, "", srcSnap.Header.Identifier, &snapshot.BuilderOptions{
		Name: "sync-rich",
	})
	require.NoError(t, err)
	require.NotNil(t, dstBuilder)

	require.NoError(t, srcSnap.Synchronize(dstBuilder))
	require.NoError(t, dstBuilder.Close())
	require.NoError(t, dstBuilder.Repository().RebuildState())

	synced, err := snapshot.Load(dstRepo, dstBuilder.Header.Identifier)
	require.NoError(t, err)
	defer synced.Close()

	fs, err := synced.Filesystem()
	require.NoError(t, err)

	// The xattr should survive into the synchronized snapshot.
	e, err := fs.GetEntry("/data/file.txt")
	require.NoError(t, err)
	rd, err := e.Xattr(fs, "user.note")
	require.NoError(t, err)
	data, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.Equal(t, "note value", string(data))
}

// TestSynchronizeLeavesSourceHeaderAlone checks that synchronizing does not
// alter the source snapshot's header, which the destination builder used to
// share and append its own source to.
func TestSynchronizeLeavesSourceHeaderAlone(t *testing.T) {
	srcRepo := ptesting.GenerateRepository(t, nil, nil, nil)
	dstRepo := ptesting.GenerateRepository(t, nil, nil, nil)

	srcSnap := ptesting.GenerateSnapshot(t, srcRepo, []ptesting.MockFile{
		ptesting.NewMockFile("hello.txt", 0644, "world"),
	})
	defer srcSnap.Close()

	before, err := srcSnap.Header.Serialize()
	require.NoError(t, err)

	dstBuilder, err := snapshot.Create(dstRepo, repository.DefaultType, "", srcSnap.Header.Identifier, &snapshot.BuilderOptions{
		Name: "sync-header",
	})
	require.NoError(t, err)

	require.NoError(t, srcSnap.Synchronize(dstBuilder))
	require.NoError(t, dstBuilder.Close())

	after, err := srcSnap.Header.Serialize()
	require.NoError(t, err)
	require.Equal(t, before, after)

	// the source must still be readable through its own header
	fs, err := srcSnap.Filesystem()
	require.NoError(t, err)
	_, err = fs.GetEntry("/hello.txt")
	require.NoError(t, err)
}

// Errors are kept one per path: a record that fails to copy on a path
// already in error must still fail the sync.
func TestSynchronizeErroredPathWithContent(t *testing.T) {
	t.Parallel()

	repo := covOnePackfilePerBlob(t)
	snap := covWriteSnapshot(t, repo, func(b *snapshot.Builder, w *covWriter) {
		covWriteFile(t, w, "/f.txt", "the content")
		require.NoError(t, w.Setxattr("/f.txt", "user.k", objects.AttributeExtended, &covBrokenReader{}))
	})
	require.Contains(t, covErrors(t, snap), "/f.txt")

	dst, err := covSynchronize(t, snap)
	require.NoError(t, err)
	copied := covLoad(t, dst, snap.Header.Identifier)
	require.Equal(t, covErrors(t, snap), covErrors(t, copied))
	require.Equal(t, "the content", covReadFile(t, copied, "/f.txt"))

	_, obj := covEntry(t, snap, "/f.txt")
	require.Len(t, obj.Chunks, 1)
	covCutPackfile(t, repo, resources.RT_CHUNK, obj.Chunks[0].ContentMAC, covCutBefore)

	dst, err = covSynchronize(t, reload(t, repo, snap))
	require.Error(t, err)
	_, err = snapshot.Load(dst, snap.Header.Identifier)
	require.ErrorIs(t, err, snapshot.ErrNotFound)
}
