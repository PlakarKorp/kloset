package state

import (
	"bytes"
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// newReadOnlyAggregate returns an aggregate over a read-only SQLState: reads
// and transactions work, every write fails, which drives the cache-error
// branches of the merge paths.
func newReadOnlyAggregate(t *testing.T) *LocalState {
	t.Helper()

	dir := t.TempDir()
	rw, err := caching.NewSQLState(dir, false)
	require.NoError(t, err)
	require.NoError(t, rw.Close())

	ro, err := caching.NewSQLState(dir, true)
	require.NoError(t, err)
	t.Cleanup(func() { ro.Close() })

	ls, err := NewLocalState(ro)
	require.NoError(t, err)
	return ls
}

// newClosedAggregate returns an aggregate whose cache has been closed.
func newClosedAggregate(t *testing.T) *LocalState {
	t.Helper()

	ls, _ := newAggregate(t)
	require.NoError(t, ls.Close())
	return ls
}

// seedAggregate puts three packfiles, three snapshot deltas, three object
// deltas and three coloured objects in the aggregate.
func seedAggregate(t *testing.T, cache *caching.SQLState) {
	t.Helper()

	c := viaTx(t, cache)
	for i := range 3 {
		pack := objects.MAC{0x10, byte(i)}
		require.NoError(t, c.PutPackfile(pack, objects.MAC{0x20, byte(i)}, time.Unix(0, int64(i+1))))
		require.NoError(t, c.PutDelta(resources.RT_SNAPSHOT, objects.MAC{0x30, byte(i)}, pack, uint64(i), uint32(i+10)))
		require.NoError(t, c.PutDelta(resources.RT_OBJECT, objects.MAC{0x40, byte(i)}, pack, uint64(i), uint32(i+10)))
		require.NoError(t, c.PutColoured(resources.RT_OBJECT, objects.MAC{0x50, byte(i)}, time.Unix(0, int64(i+1))))
	}
}

func TestLocalStateListContents(t *testing.T) {
	ls, cache := newAggregate(t)
	seedAggregate(t, cache)

	packs := drain(t, ls.ListPackfiles())
	require.ElementsMatch(t, []objects.MAC{{0x10, 0}, {0x10, 1}, {0x10, 2}}, packs)

	for _, pe := range drain(t, ls.ListPackfileEntries()) {
		i := pe.Packfile[1]
		require.Equal(t, objects.MAC{0x20, i}, pe.StateID)
		require.Equal(t, int64(i+1), pe.Timestamp.UnixNano())
	}

	require.ElementsMatch(t, []objects.MAC{{0x30, 0}, {0x30, 1}, {0x30, 2}}, drain(t, ls.ListSnapshots()))

	objs := drain(t, ls.ListObjectsOfType(resources.RT_OBJECT))
	require.Len(t, objs, 3)
	for _, de := range objs {
		i := de.Blob[1]
		require.Equal(t, resources.RT_OBJECT, de.Type)
		require.Equal(t, Location{Packfile: objects.MAC{0x10, i}, Offset: uint64(i), Length: uint32(i + 10)}, de.Location)
	}

	ces := drain(t, ls.ListColouredResources(resources.RT_OBJECT))
	require.Len(t, ces, 3)
	for _, ce := range ces {
		require.Equal(t, resources.RT_OBJECT, ce.Type)
		require.Equal(t, int64(ce.Blob[1]+1), ce.When.UnixNano())
	}
	require.Empty(t, drain(t, ls.ListColouredResources(resources.RT_SNAPSHOT)))

	// Every delta's packfile is known: nothing is orphaned.
	require.Empty(t, drain(t, ls.ListOrphanDeltas()))
}

func TestLocalStateListEarlyBreak(t *testing.T) {
	ls, cache := newAggregate(t)
	seedAggregate(t, cache)

	// firstOf consumes one item and stops.
	firstOf := func(next func(stop func() bool)) int {
		n := 0
		next(func() bool { n++; return false })
		return n
	}

	cases := map[string]func(stop func() bool){
		"ListPackfiles": func(stop func() bool) {
			for range ls.ListPackfiles() {
				if !stop() {
					break
				}
			}
		},
		"ListPackfileEntries": func(stop func() bool) {
			for range ls.ListPackfileEntries() {
				if !stop() {
					break
				}
			}
		},
		"ListSnapshots": func(stop func() bool) {
			for range ls.ListSnapshots() {
				if !stop() {
					break
				}
			}
		},
		"ListObjectsOfType": func(stop func() bool) {
			for range ls.ListObjectsOfType(resources.RT_OBJECT) {
				if !stop() {
					break
				}
			}
		},
		"ListColouredResources": func(stop func() bool) {
			for range ls.ListColouredResources(resources.RT_OBJECT) {
				if !stop() {
					break
				}
			}
		},
	}
	for name, it := range cases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, 1, firstOf(it))
		})
	}
}

func TestLocalStateClosedCache(t *testing.T) {
	t.Run("constructors and merges fail", func(t *testing.T) {
		cache := newSQLState(t)
		require.NoError(t, cache.Close())
		_, err := NewLocalState(cache)
		require.Error(t, err)

		ls := newClosedAggregate(t)
		require.Error(t, ls.UpdateSerialOr(uuid.New()))
		require.Error(t, ls.MergeState(objects.MAC{1}, errReader{t}, legacyV110))
		require.Error(t, ls.MergeStateFromCache(objects.MAC{1}, newScanCache(t)))
	})

	t.Run("blob lookups", func(t *testing.T) {
		ls := newClosedAggregate(t)
		require.False(t, ls.BlobExists(resources.RT_OBJECT, objects.MAC{1}))
		_, found, err := ls.GetSubpartForBlob(resources.RT_OBJECT, objects.MAC{1})
		require.Error(t, err)
		require.False(t, found)
	})

	// Each iterator surfaces the cache error, both when the consumer keeps
	// going and when it stops at the first error.
	ls := newClosedAggregate(t)
	iters := map[string]func(stop bool) int{
		"ListPackfiles": func(stop bool) (n int) {
			for v, err := range ls.ListPackfiles() {
				require.Error(t, err)
				require.Equal(t, objects.NilMac, v)
				if n++; stop {
					break
				}
			}
			return
		},
		"ListPackfileEntries": func(stop bool) (n int) {
			for v, err := range ls.ListPackfileEntries() {
				require.Error(t, err)
				require.Equal(t, PackfileEntry{}, v)
				if n++; stop {
					break
				}
			}
			return
		},
		"ListSnapshots": func(stop bool) (n int) {
			for v, err := range ls.ListSnapshots() {
				require.Error(t, err)
				require.Equal(t, objects.NilMac, v)
				if n++; stop {
					break
				}
			}
			return
		},
		"ListOrphanDeltas": func(stop bool) (n int) {
			for v, err := range ls.ListOrphanDeltas() {
				require.Error(t, err)
				require.Equal(t, DeltaEntry{}, v)
				if n++; stop {
					break
				}
			}
			return
		},
		"ListObjectsOfType": func(stop bool) (n int) {
			for v, err := range ls.ListObjectsOfType(resources.RT_OBJECT) {
				require.Error(t, err)
				require.Equal(t, DeltaEntry{}, v)
				if n++; stop {
					break
				}
			}
			return
		},
		"ListColouredResources": func(stop bool) (n int) {
			for v, err := range ls.ListColouredResources(resources.RT_OBJECT) {
				require.Error(t, err)
				require.Equal(t, ColouredEntry{}, v)
				if n++; stop {
					break
				}
			}
			return
		},
	}
	for name, it := range iters {
		t.Run(name, func(t *testing.T) {
			require.GreaterOrEqual(t, it(false), 1)
			require.Equal(t, 1, it(true))
		})
	}
}

func TestLocalStateMergeCacheErrors(t *testing.T) {
	stateID := objects.MAC{0xAB}
	mt := testMetadata()

	streams := map[string]func(s *legacyStream){
		"empty": func(s *legacyStream) {},
		"delete delta": func(s *legacyStream) {
			s.entry(ET_DELETE, (&DeleteEntry{Type: ET_LOCATIONS}).ToBytes())
		},
		"delete coloured": func(s *legacyStream) {
			s.entry(ET_DELETE, (&DeleteEntry{Type: ET_COLOURED}).ToBytes())
		},
		"delete packfile": func(s *legacyStream) {
			s.entry(ET_DELETE, (&DeleteEntry{Type: ET_PACKFILE}).ToBytes())
		},
		"delta":         func(s *legacyStream) { s.entry(ET_LOCATIONS, (&DeltaEntry{}).ToBytes()) },
		"coloured":      func(s *legacyStream) { s.entry(ET_COLOURED, (&ColouredEntry{}).ToBytes()) },
		"packfile":      func(s *legacyStream) { s.entry(ET_PACKFILE, (&PackfileEntry{}).ToBytes()) },
		"configuration": func(s *legacyStream) { s.entry(ET_CONFIGURATION, (&ConfigurationEntry{Key: "k"}).ToBytes()) },
	}

	for name, build := range streams {
		for _, ver := range []versioning.Version{legacyV110, legacyV100} {
			isDelete := len(name) > 6 && name[:6] == "delete"
			if isDelete && ver == legacyV100 {
				continue // v1.0.0 has no delete entries
			}
			t.Run(name+"/"+ver.String(), func(t *testing.T) {
				s := &legacyStream{}
				if ver == legacyV110 {
					s.header(mt.Parent)
				}
				build(s)
				s.trailer(mt)

				ls := newReadOnlyAggregate(t)
				before := ls.Metadata
				require.Error(t, ls.MergeState(stateID, bytes.NewReader(s.Bytes()), ver))
				// A failed merge leaves the in-memory metadata untouched.
				require.Equal(t, before, ls.Metadata)
			})
		}
	}
}

func TestLocalStateMergeFromCacheErrors(t *testing.T) {
	stateID := objects.MAC{0xAB}
	cases := map[string]func(t *testing.T, sc *caching.ScanCache){
		"empty": func(t *testing.T, sc *caching.ScanCache) {},
		"delta": func(t *testing.T, sc *caching.ScanCache) {
			de := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{1}}
			require.NoError(t, sc.PutDelta(de.Type, de.Blob, de.Location.Packfile, de.ToBytes()))
		},
		"coloured": func(t *testing.T, sc *caching.ScanCache) {
			ce := ColouredEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{1}}
			require.NoError(t, sc.PutColoured(ce.Type, ce.Blob, ce.ToBytes()))
		},
		"packfile": func(t *testing.T, sc *caching.ScanCache) {
			pe := PackfileEntry{Packfile: objects.MAC{1}}
			require.NoError(t, sc.PutPackfile(pe.Packfile, pe.ToBytes()))
		},
		"configuration": func(t *testing.T, sc *caching.ScanCache) {
			ce := ConfigurationEntry{Key: "k"}
			require.NoError(t, sc.PutConfiguration(ce.Key, ce.ToBytes()))
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			sc := newScanCache(t)
			seed(t, sc)
			require.Error(t, newReadOnlyAggregate(t).MergeStateFromCache(stateID, sc))
		})
	}

	t.Run("corrupted entry is not published", func(t *testing.T) {
		ls, cache := newAggregate(t)
		sc := newScanCache(t)
		require.NoError(t, sc.PutPackfile(objects.MAC{1}, []byte{0xFF}))
		require.Error(t, ls.MergeStateFromCache(stateID, sc))
		has, err := viaTx(t, cache).HasState(stateID)
		require.NoError(t, err)
		require.False(t, has)
	})
}

func TestUpdateSerialOrCorruptedState(t *testing.T) {
	ls, cache := newAggregate(t)
	require.NoError(t, viaTx(t, cache).PutState(objects.MAC{1}, []byte{0xC1})) // invalid msgpack
	require.Error(t, ls.UpdateSerialOr(uuid.New()))
}

func TestStateBlobExists(t *testing.T) {
	blob := objects.MAC{0x01}
	pack := objects.MAC{0x10}
	de := DeltaEntry{Type: resources.RT_OBJECT, Blob: blob, Location: Location{Packfile: pack}}

	cases := []struct {
		name  string
		setup func(t *testing.T, st *State, sc *caching.ScanCache)
		want  bool
	}{
		{"unknown blob", func(t *testing.T, st *State, sc *caching.ScanCache) {}, false},
		{"packfile unknown", func(t *testing.T, st *State, sc *caching.ScanCache) {
			require.NoError(t, st.PutDelta(&de))
		}, false},
		{"live", func(t *testing.T, st *State, sc *caching.ScanCache) {
			require.NoError(t, st.PutDelta(&de))
			require.NoError(t, st.PutPackfile(objects.MAC{0x99}, pack))
		}, true},
		{"packfile coloured", func(t *testing.T, st *State, sc *caching.ScanCache) {
			require.NoError(t, st.PutDelta(&de))
			require.NoError(t, st.PutPackfile(objects.MAC{0x99}, pack))
			require.NoError(t, st.ColourResource(resources.RT_PACKFILE, pack))
		}, false},
		{"corrupted delta is skipped", func(t *testing.T, st *State, sc *caching.ScanCache) {
			require.NoError(t, sc.PutDelta(de.Type, blob, objects.MAC{0x11}, []byte{0xFF}))
		}, false},
		{"corrupted delta then live one", func(t *testing.T, st *State, sc *caching.ScanCache) {
			require.NoError(t, sc.PutDelta(de.Type, blob, objects.MAC{0x00}, []byte{0xFF}))
			require.NoError(t, st.PutDelta(&de))
			require.NoError(t, st.PutPackfile(objects.MAC{0x99}, pack))
		}, true},
		{"other type", func(t *testing.T, st *State, sc *caching.ScanCache) {
			other := de
			other.Type = resources.RT_CHUNK
			require.NoError(t, st.PutDelta(&other))
			require.NoError(t, st.PutPackfile(objects.MAC{0x99}, pack))
		}, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, sc := newDeltaState(t)
			tc.setup(t, st, sc)
			require.Equal(t, tc.want, st.BlobExists(resources.RT_OBJECT, blob))
		})
	}
}

func TestStateHasColouredResource(t *testing.T) {
	st, _ := newDeltaState(t)

	has, err := st.HasColouredResource(resources.RT_OBJECT, objects.MAC{1})
	require.NoError(t, err)
	require.False(t, has)

	require.NoError(t, st.ColourResource(resources.RT_OBJECT, objects.MAC{1}))
	has, err = st.HasColouredResource(resources.RT_OBJECT, objects.MAC{1})
	require.NoError(t, err)
	require.True(t, has)

	// Colouring is per type.
	has, err = st.HasColouredResource(resources.RT_SNAPSHOT, objects.MAC{1})
	require.NoError(t, err)
	require.False(t, has)
}

func TestLocalStateDeserializeWrongLengths(t *testing.T) {
	mt := testMetadata()
	short := []byte{1, 2, 3}
	cases := []struct {
		et   EntryType
		v100 bool
		want string
	}{
		{ET_DELETE, false, "delete entry wrong length"},
		{ET_LOCATIONS, true, "delta entry wrong length"},
		{ET_COLOURED, true, "coloured entry wrong length"},
		{ET_PACKFILE, true, "packfile entry wrong length"},
	}
	for _, tc := range cases {
		for _, ver := range []versioning.Version{legacyV110, legacyV100} {
			if ver == legacyV100 && !tc.v100 {
				continue
			}
			t.Run(tc.want+"/"+ver.String(), func(t *testing.T) {
				s := &legacyStream{}
				if ver == legacyV110 {
					s.header(mt.Parent)
				}
				s.raw(tc.et, uint32(len(short)), short).trailer(mt)

				ls, cache := newAggregate(t)
				stateID := objects.MAC{0x01}
				err := ls.MergeState(stateID, bytes.NewReader(s.Bytes()), ver)
				require.ErrorContains(t, err, tc.want)

				has, err := viaTx(t, cache).HasState(stateID)
				require.NoError(t, err)
				require.False(t, has)
			})
		}
	}
}

func TestLocalStateDeserializeV100RichStream(t *testing.T) {
	s, mt, de, _ := richV100Stream()
	valid := s.Bytes()

	ls, _ := newAggregate(t)
	require.NoError(t, ingestV100(ls, bytes.NewReader(valid)))
	objs := drain(t, ls.ListObjectsOfType(resources.RT_OBJECT))
	require.Equal(t, []DeltaEntry{de}, objs)
	require.Len(t, drain(t, ls.ListPackfiles()), 1)
	require.Len(t, drain(t, ls.ListColouredResources(resources.RT_OBJECT)), 1)

	// MergeState publishes the stream's metadata (v1.0.0 has no parent).
	stateID := objects.MAC{0x77}
	ls2, _ := newAggregate(t)
	require.NoError(t, ls2.MergeState(stateID, bytes.NewReader(valid), legacyV100))
	require.Equal(t, objects.NilMac, ls2.Metadata.Parent)
	require.Equal(t, mt.Serial, ls2.Metadata.Serial)
	require.Equal(t, mt.Timestamp.UnixNano(), ls2.Metadata.Timestamp.UnixNano())

	// Truncated at any offset, the stream is rejected.
	for cutoff := 0; cutoff < len(valid); cutoff++ {
		require.Error(t, ingestV100(ls, &failAfterReader{data: valid, max: cutoff}), "cutoff=%d", cutoff)
	}
}

func TestLocalStateListOrphanDeltas(t *testing.T) {
	ls, cache := newAggregate(t)
	c := viaTx(t, cache)
	require.NoError(t, c.PutPackfile(objects.MAC{0x10}, objects.MAC{0x20}, time.Now()))
	require.NoError(t, c.PutDelta(resources.RT_OBJECT, objects.MAC{0x01}, objects.MAC{0x10}, 0, 1))
	require.NoError(t, c.PutDelta(resources.RT_CHUNK, objects.MAC{0x02}, objects.MAC{0x11}, 3, 4))

	// The orphan's packfile is not listed by the state...
	require.Equal(t, []objects.MAC{{0x10}}, drain(t, ls.ListPackfiles()))

	// ...so it is the one orphan delta.
	require.Equal(t, []DeltaEntry{{
		Type:     resources.RT_CHUNK,
		Blob:     objects.MAC{0x02},
		Location: Location{Packfile: objects.MAC{0x11}, Offset: 3, Length: 4},
	}}, drain(t, ls.ListOrphanDeltas()))
}
