package snapshot_test

import (
	"testing"

	"github.com/PlakarKorp/kloset/encryption/keypair"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// covSignedSnapshot commits a snapshot signed with kp, the way a client with
// a keypair does: the identity goes in the header, PutSnapshot signs it.
func covSignedSnapshot(t *testing.T, repo *repository.Repository, kp *keypair.KeyPair) *snapshot.Snapshot {
	t.Helper()

	repo.AppContext().Keypair = kp
	t.Cleanup(func() { repo.AppContext().Keypair = nil })

	builder, err := snapshot.Create(repo, repository.DefaultType, "", objects.NilMac, &snapshot.BuilderOptions{Name: "signed"})
	require.NoError(t, err)
	builder.Header.Identity.Identifier = uuid.New()
	builder.Header.Identity.PublicKey = kp.PublicKey

	w, err := covNewWriter(builder, "mem://signed", "mem", "/")
	require.NoError(t, err)
	covWriteFile(t, w, "/signed.txt", "signed content")
	require.NoError(t, w.Close())
	require.NoError(t, builder.Commit())
	require.NoError(t, builder.Close())
	require.NoError(t, repo.RebuildState())

	return covLoad(t, repo, builder.Header.Identifier)
}

func TestVerifySignedSnapshot(t *testing.T) {
	t.Parallel()
	kp, err := keypair.Generate()
	require.NoError(t, err)

	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := covSignedSnapshot(t, repo, kp)

	ok, err := snap.Verify()
	require.NoError(t, err)
	require.True(t, ok)

	// the signature blob is part of what the snapshot references
	sigPack := packfileOf(t, repo, resources.RT_SIGNATURE, snap.Header.Identifier)
	seen, errs := listPackfiles(t, snap)
	require.Empty(t, errs)
	require.Contains(t, seen, sigPack)
}

func TestVerifyRejectsTamperedHeader(t *testing.T) {
	t.Parallel()
	kp, err := keypair.Generate()
	require.NoError(t, err)

	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := covSignedSnapshot(t, repo, kp)

	snap.Header.Name = "forged"
	ok, err := snap.Verify()
	require.NoError(t, err)
	require.False(t, ok)
}

func TestVerifyRejectsOtherKey(t *testing.T) {
	t.Parallel()
	kp, err := keypair.Generate()
	require.NoError(t, err)
	other, err := keypair.Generate()
	require.NoError(t, err)

	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := covSignedSnapshot(t, repo, kp)

	snap.Header.Identity.PublicKey = other.PublicKey
	ok, err := snap.Verify()
	require.NoError(t, err)
	require.False(t, ok)
}
