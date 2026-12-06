package snapshot_test

import (
	"context"
	"testing"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/snapshot"
	"github.com/stretchr/testify/require"
)

// covStubImporter is an importer with configurable identity that imports
// nothing.
type covStubImporter struct {
	origin, typ, root string
	flags             location.Flags
}

func (s covStubImporter) Origin() string                  { return s.origin }
func (s covStubImporter) Type() string                    { return s.typ }
func (s covStubImporter) Root() string                    { return s.root }
func (s covStubImporter) Flags() location.Flags           { return s.flags }
func (s covStubImporter) Ping(ctx context.Context) error  { return nil }
func (s covStubImporter) Close(ctx context.Context) error { return nil }
func (s covStubImporter) Import(ctx context.Context, records chan<- *connectors.Record, results <-chan *connectors.Result) (map[string]string, error) {
	close(records)
	return nil, nil
}

// Importers merged in one source must agree on origin, type and flags.
func TestSourceRejectsMismatchedImporters(t *testing.T) {
	t.Parallel()
	base := covStubImporter{origin: "host", typ: "fs", root: "/a"}

	for name, other := range map[string]covStubImporter{
		"origin": {origin: "elsewhere", typ: "fs", root: "/b"},
		"type":   {origin: "host", typ: "s3", root: "/b"},
		"flags":  {origin: "host", typ: "fs", root: "/b", flags: location.FLAG_NEEDACK},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := snapshot.NewSource(context.Background(), base, other)
			require.ErrorContains(t, err, "mismatched "+name)
		})
	}
}

// An importer type that cannot merge refuses a second root.
func TestSourceNoMerge(t *testing.T) {
	t.Parallel()
	a := covStubImporter{origin: "host", typ: "fs", root: "/a", flags: location.FLAG_NOMERGE}
	b := covStubImporter{origin: "host", typ: "fs", root: "/b", flags: location.FLAG_NOMERGE}

	_, err := snapshot.NewSource(context.Background(), a, b)
	require.Error(t, err)

	s, err := snapshot.NewSource(context.Background(), a)
	require.NoError(t, err)
	require.Equal(t, "/a", s.Root())
}

// Roots are deduplicated against "/" and fall back to "/" when they share
// no common prefix.
func TestSourceRoots(t *testing.T) {
	t.Parallel()
	imp := func(root string) covStubImporter {
		return covStubImporter{origin: "host", typ: "fs", root: root}
	}

	s, err := snapshot.NewSource(context.Background(), imp("/etc"), imp("/"), imp("/var/log"))
	require.NoError(t, err)
	require.Len(t, s.Importers(), 1)
	require.Equal(t, "/", s.Root())

	s, err = snapshot.NewSource(context.Background(), imp("/etc/x"), imp("/var/y"))
	require.NoError(t, err)
	require.Len(t, s.Importers(), 2)
	require.Equal(t, "/", s.Root())

	s, err = snapshot.NewSource(context.Background())
	require.NoError(t, err)
	require.Empty(t, s.Importers())
	require.Equal(t, "/", s.Root())
}
