package state

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

var (
	legacyV110 = versioning.FromString("1.1.0")
	legacyV100 = versioning.FromString("1.0.0")
)

// newLegacyCache returns the pebble repository cache, the aggregate cache
// `plakar repair` feeds LegacyState with.
func newLegacyCache(t *testing.T) LegacyStateCache {
	t.Helper()

	man := caching.NewManager(pebble.Constructor(t.TempDir()))
	t.Cleanup(func() { man.Close() })

	cache, err := man.Repository(uuid.New())
	require.NoError(t, err)
	return cache
}

func newLegacy(t *testing.T) (*LegacyState, LegacyStateCache) {
	t.Helper()

	cache := newLegacyCache(t)
	ls, err := NewLegacyState(cache)
	require.NoError(t, err)
	return ls, cache
}

// newLegacyScan returns a LegacyState over a ScanCache, the unitary role
// (repair's rebuilt states, diag's state loading); only this role can be
// serialized.
func newLegacyScan(t *testing.T) (*LegacyState, LegacyStateCache) {
	t.Helper()

	cache := newScanCache(t)
	ls, err := NewLegacyState(cache)
	require.NoError(t, err)
	return ls, cache
}

// faultyLegacyCache wraps a real cache and fails the named methods.
type faultyLegacyCache struct {
	LegacyStateCache
	fail   map[string]error
	latest objects.MAC
}

func (f *faultyLegacyCache) err(name string) error { return f.fail[name] }

func (f *faultyLegacyCache) GetLatestState() (objects.MAC, error) {
	if err := f.err("GetLatestState"); err != nil {
		return objects.MAC{0xEE}, err
	}
	return f.latest, nil
}

func (f *faultyLegacyCache) HasState(id objects.MAC) (bool, error) {
	if err := f.err("HasState"); err != nil {
		return false, err
	}
	return f.LegacyStateCache.HasState(id)
}

func (f *faultyLegacyCache) PutState(id objects.MAC, data []byte) error {
	if err := f.err("PutState"); err != nil {
		return err
	}
	return f.LegacyStateCache.PutState(id, data)
}

func (f *faultyLegacyCache) PutDelta(t resources.Type, b, p objects.MAC, data []byte) error {
	if err := f.err("PutDelta"); err != nil {
		return err
	}
	return f.LegacyStateCache.PutDelta(t, b, p, data)
}

func (f *faultyLegacyCache) PutColoured(t resources.Type, b objects.MAC, data []byte) error {
	if err := f.err("PutColoured"); err != nil {
		return err
	}
	return f.LegacyStateCache.PutColoured(t, b, data)
}

func (f *faultyLegacyCache) PutPackfile(p objects.MAC, data []byte) error {
	if err := f.err("PutPackfile"); err != nil {
		return err
	}
	return f.LegacyStateCache.PutPackfile(p, data)
}

func (f *faultyLegacyCache) HasPackfile(p objects.MAC) (bool, error) {
	if err := f.err("HasPackfile"); err != nil {
		return false, err
	}
	return f.LegacyStateCache.HasPackfile(p)
}

func (f *faultyLegacyCache) GetConfiguration(key string) ([]byte, error) {
	if err := f.err("GetConfiguration"); err != nil {
		return nil, err
	}
	return f.LegacyStateCache.GetConfiguration(key)
}

func (f *faultyLegacyCache) PutConfiguration(key string, data []byte) error {
	if err := f.err("PutConfiguration"); err != nil {
		return err
	}
	return f.LegacyStateCache.PutConfiguration(key, data)
}

func faulty(t *testing.T, fail map[string]error) (*LegacyState, *faultyLegacyCache) {
	t.Helper()
	fc := &faultyLegacyCache{LegacyStateCache: newLegacyCache(t), fail: fail}
	return &LegacyState{cache: fc, configuration: map[string]ConfigurationEntry{}}, fc
}

// legacyStream hand-builds a serialized state stream.
type legacyStream struct{ bytes.Buffer }

func (s *legacyStream) header(parent objects.MAC) *legacyStream {
	s.Write(parent[:])
	return s
}

func (s *legacyStream) raw(et EntryType, length uint32, payload []byte) *legacyStream {
	s.WriteByte(byte(et))
	writeUint32LE(&s.Buffer, length)
	s.Write(payload)
	return s
}

func (s *legacyStream) entry(et EntryType, payload []byte) *legacyStream {
	return s.raw(et, uint32(len(payload)), payload)
}

func (s *legacyStream) trailer(mt Metadata) *legacyStream {
	s.WriteByte(byte(ET_METADATA))
	writeUint32LE(&s.Buffer, uint32(mt.Version))
	writeUint64LE(&s.Buffer, uint64(mt.Timestamp.UnixNano()))
	s.Write(mt.Serial[:])
	return s
}

func testMetadata() Metadata {
	return Metadata{
		Parent:    objects.MAC{0xAA, 0xBB},
		Version:   versioning.FromString(VERSION),
		Timestamp: time.Unix(0, 1_700_000_000_123_456_789),
		Serial:    uuid.MustParse("01234567-89ab-cdef-0123-456789abcdef"),
	}
}

func requireSameMetadata(t *testing.T, want, got Metadata) {
	t.Helper()
	require.Equal(t, want.Parent, got.Parent)
	require.Equal(t, want.Version, got.Version)
	require.Equal(t, want.Timestamp.UnixNano(), got.Timestamp.UnixNano())
	require.Equal(t, want.Serial, got.Serial)
}

func drain[V any](t *testing.T, it func(func(V, error) bool)) []V {
	t.Helper()
	var out []V
	for v, err := range it {
		require.NoError(t, err)
		out = append(out, v)
	}
	return out
}

// errReader fails the test if the stream is read at all.
type errReader struct{ t *testing.T }

func (r errReader) Read([]byte) (int, error) {
	r.t.Fatal("stream must not be read")
	return 0, io.ErrUnexpectedEOF
}

func TestNewLegacyState(t *testing.T) {
	t.Run("parent is the latest state", func(t *testing.T) {
		fc := &faultyLegacyCache{LegacyStateCache: newLegacyCache(t), latest: objects.MAC{0x42}}
		before := time.Now()
		ls, err := NewLegacyState(fc)
		require.NoError(t, err)
		require.Equal(t, objects.MAC{0x42}, ls.Metadata.Parent)
		require.Equal(t, versioning.FromString(VERSION), ls.Metadata.Version)
		require.False(t, ls.Metadata.Timestamp.Before(before))
		require.NotNil(t, ls.configuration)
	})

	t.Run("latest state error is ignored", func(t *testing.T) {
		// Documented: a fresh repository may fail GetLatestState, the state
		// is then created without a parent.
		fc := &faultyLegacyCache{LegacyStateCache: newLegacyCache(t),
			fail: map[string]error{"GetLatestState": errFault}}
		ls, err := NewLegacyState(fc)
		require.NoError(t, err)
		require.NotNil(t, ls)
	})
}

// populateLegacy fills a legacy state with one entry of each serialized kind
// and returns what was put.
func populateLegacy(t *testing.T, ls *LegacyState, cache LegacyStateCache) (DeltaEntry, PackfileEntry, ColouredEntry, ConfigurationEntry) {
	t.Helper()

	de := DeltaEntry{
		Type:     resources.RT_CHUNK,
		Version:  versioning.FromString("1.0.0"),
		Blob:     objects.MAC{0x01},
		Location: Location{Packfile: objects.MAC{0x10}, Offset: 12, Length: 34},
		Flags:    7,
	}
	require.NoError(t, ls.PutDelta(&de))

	stateID := objects.MAC{0x30}
	before := time.Now()
	require.NoError(t, ls.PutPackfile(stateID, de.Location.Packfile))
	pes := drain(t, ls.ListPackfileEntries())
	require.Len(t, pes, 1)
	require.Equal(t, de.Location.Packfile, pes[0].Packfile)
	require.Equal(t, stateID, pes[0].StateID)
	require.False(t, pes[0].Timestamp.Before(before))

	ce := ColouredEntry{Type: resources.RT_SNAPSHOT, Blob: objects.MAC{0x02}, When: time.Unix(0, 99)}
	require.NoError(t, cache.PutColoured(ce.Type, ce.Blob, ce.ToBytes()))

	conf := ConfigurationEntry{Key: "k", Value: []byte("v"), CreatedAt: time.Unix(0, 1234)}
	require.NoError(t, cache.PutConfiguration(conf.Key, conf.ToBytes()))

	return de, pes[0], ce, conf
}

func TestLegacySerializeRoundTrip(t *testing.T) {
	src, srcCache := newLegacyScan(t)
	src.Metadata = testMetadata()
	de, pe, ce, conf := populateLegacy(t, src, srcCache)

	var buf bytes.Buffer
	require.NoError(t, src.SerializeToStream(&buf))

	// The header can be read back with the public helper.
	hdr, err := ReadHeader(bytes.NewReader(buf.Bytes()), legacyV110)
	require.NoError(t, err)
	require.Equal(t, src.Metadata.Parent, hdr.Parent)

	dstCache := newScanCache(t)
	dst, err := LegacyFromStream(bytes.NewReader(buf.Bytes()), legacyV110, dstCache)
	require.NoError(t, err)
	requireSameMetadata(t, src.Metadata, dst.Metadata)

	require.Equal(t, []DeltaEntry{de}, drain(t, dst.ListObjectsOfType(resources.RT_CHUNK)))
	require.Empty(t, drain(t, dst.ListObjectsOfType(resources.RT_OBJECT)))

	pes := drain(t, dst.ListPackfileEntries())
	require.Len(t, pes, 1)
	require.Equal(t, pe.Packfile, pes[0].Packfile)
	require.Equal(t, pe.StateID, pes[0].StateID)
	require.Equal(t, pe.Timestamp.UnixNano(), pes[0].Timestamp.UnixNano())

	ces := drain(t, dst.ListColouredResources(resources.RT_SNAPSHOT))
	require.Len(t, ces, 1)
	require.Equal(t, ce.Blob, ces[0].Blob)
	require.Equal(t, ce.When.UnixNano(), ces[0].When.UnixNano())

	raw, err := dstCache.GetConfiguration(conf.Key)
	require.NoError(t, err)
	got, err := ConfigurationEntryFromBytes(raw)
	require.NoError(t, err)
	require.Equal(t, conf.Value, got.Value)
	require.Equal(t, conf.CreatedAt.UnixNano(), got.CreatedAt.UnixNano())

	// Re-serializing the loaded state yields the same bytes.
	var again bytes.Buffer
	require.NoError(t, dst.SerializeToStream(&again))
	require.Equal(t, buf.Bytes(), again.Bytes())
}

// addLegacyDelete records a pending delete in a ScanCache-backed state, so
// that serialization emits an ET_DELETE entry.
func addLegacyDelete(t *testing.T, cache LegacyStateCache) {
	t.Helper()
	del := DeleteEntry{Type: ET_LOCATIONS, BlobType: resources.RT_OBJECT, Blob: objects.MAC{0xD1}, Packfile: objects.MAC{0xD2}}
	require.NoError(t, cache.(*caching.ScanCache).PutDeleted(uint8(ET_LOCATIONS), del.Blob, del.ToBytes()))
}

func TestLegacyFromStreamV110UnknownEntrySkipped(t *testing.T) {
	de := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{0x01}, Location: Location{Packfile: objects.MAC{0x10}}}
	pe := PackfileEntry{Packfile: objects.MAC{0x10}}
	mt := testMetadata()
	s := (&legacyStream{}).header(mt.Parent)
	s.entry(EntryType(0x7F), []byte("future")).
		entry(ET_LOCATIONS, de.ToBytes()).
		entry(ET_PACKFILE, pe.ToBytes()).
		trailer(mt)

	ls, err := LegacyFromStream(bytes.NewReader(s.Bytes()), legacyV110, newScanCache(t))
	require.NoError(t, err)
	requireSameMetadata(t, mt, ls.Metadata)
	require.Equal(t, []DeltaEntry{de}, drain(t, ls.ListObjectsOfType(resources.RT_OBJECT)))
}

func TestLegacySerializeWriteErrorsAtEveryOffset(t *testing.T) {
	src, srcCache := newLegacyScan(t)
	src.Metadata = testMetadata()
	populateLegacy(t, src, srcCache)
	addLegacyDelete(t, srcCache)

	var probe bytes.Buffer
	require.NoError(t, src.SerializeToStream(&probe))

	for cutoff := 0; cutoff < probe.Len(); cutoff++ {
		err := src.SerializeToStream(&failAfterWriter{after: cutoff})
		require.ErrorIs(t, err, errFault, "cutoff=%d", cutoff)
	}
}

// richV100Stream builds a v1.0.0 stream (no header) with one entry of each
// kind plus an unknown one, and returns it with what it carries.
func richV100Stream() (*legacyStream, Metadata, DeltaEntry, ConfigurationEntry) {
	mt := testMetadata()
	de := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{0x05},
		Location: Location{Packfile: objects.MAC{0x50}, Offset: 1, Length: 2}}
	pe := PackfileEntry{Packfile: objects.MAC{0x50}, StateID: objects.MAC{0x51}, Timestamp: time.Unix(0, 5)}
	ce := ColouredEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{0x06}, When: time.Unix(0, 6)}
	conf := ConfigurationEntry{Key: "k1", Value: []byte("v1"), CreatedAt: time.Unix(0, 7)}

	s := &legacyStream{}
	s.entry(ET_LOCATIONS, de.ToBytes()).
		entry(ET_PACKFILE, pe.ToBytes()).
		entry(ET_COLOURED, ce.ToBytes()).
		entry(ET_CONFIGURATION, conf.ToBytes()).
		entry(EntryType(0x7F), []byte("future entry, skipped")).
		trailer(mt)
	return s, mt, de, conf
}

func TestLegacyFromStreamV100(t *testing.T) {
	s, mt, de, _ := richV100Stream()

	cache := newLegacyCache(t)
	ls, err := LegacyFromStream(bytes.NewReader(s.Bytes()), legacyV100, cache)
	require.NoError(t, err)

	require.Equal(t, objects.NilMac, ls.Metadata.Parent)
	require.Equal(t, mt.Version, ls.Metadata.Version)
	require.Equal(t, mt.Timestamp.UnixNano(), ls.Metadata.Timestamp.UnixNano())
	require.Equal(t, mt.Serial, ls.Metadata.Serial)

	require.Equal(t, []DeltaEntry{de}, drain(t, ls.ListObjectsOfType(resources.RT_OBJECT)))
	require.Len(t, drain(t, ls.ListPackfileEntries()), 1)
	require.Len(t, drain(t, ls.ListColouredResources(resources.RT_OBJECT)), 1)
	raw, err := cache.GetConfiguration("k1")
	require.NoError(t, err)
	require.NotNil(t, raw)
}

func TestLegacyFromStreamV100ReadErrorsAtEveryOffset(t *testing.T) {
	s, _, _, _ := richV100Stream()
	valid := s.Bytes()
	// Writes are idempotent puts, one cache serves every cutoff.
	cache := newScanCache(t)
	for cutoff := 0; cutoff < len(valid); cutoff++ {
		_, err := LegacyFromStream(&failAfterReader{data: valid, max: cutoff}, legacyV100, cache)
		require.Error(t, err, "cutoff=%d", cutoff)
	}
}

func TestLegacyFromStreamV110ReadErrorsAtEveryOffset(t *testing.T) {
	src, srcCache := newLegacyScan(t)
	src.Metadata = testMetadata()
	populateLegacy(t, src, srcCache)
	addLegacyDelete(t, srcCache)
	var buf bytes.Buffer
	require.NoError(t, src.SerializeToStream(&buf))
	valid := buf.Bytes()

	cache := newScanCache(t)
	for cutoff := 0; cutoff < len(valid); cutoff++ {
		_, err := LegacyFromStream(&failAfterReader{data: valid, max: cutoff}, legacyV110, cache)
		require.Error(t, err, "cutoff=%d", cutoff)
	}
}

func TestLegacyDeserializeDeletes(t *testing.T) {
	ls, cache := newLegacy(t)

	de := DeltaEntry{Type: resources.RT_CHUNK, Blob: objects.MAC{0x01}, Location: Location{Packfile: objects.MAC{0x10}}}
	require.NoError(t, ls.PutDelta(&de))
	require.NoError(t, ls.PutPackfile(objects.MAC{0x99}, objects.MAC{0x10}))
	require.NoError(t, ls.PutPackfile(objects.MAC{0x99}, objects.MAC{0x11}))
	ce := ColouredEntry{Type: resources.RT_SNAPSHOT, Blob: objects.MAC{0x02}, When: time.Now()}
	require.NoError(t, cache.PutColoured(ce.Type, ce.Blob, ce.ToBytes()))

	s := (&legacyStream{}).header(objects.MAC{0x77})
	for _, del := range []DeleteEntry{
		{Type: ET_LOCATIONS, BlobType: de.Type, Blob: de.Blob, Packfile: de.Location.Packfile},
		{Type: ET_COLOURED, BlobType: ce.Type, Blob: ce.Blob},
		{Type: ET_PACKFILE, Packfile: objects.MAC{0x11}},
	} {
		s.entry(ET_DELETE, del.ToBytes())
	}
	mt := testMetadata()
	s.trailer(mt)

	require.NoError(t, ls.deserializeFromStream(bytes.NewReader(s.Bytes())))
	require.Equal(t, objects.MAC{0x77}, ls.Metadata.Parent)

	// The delta's packfile (0x10) is still known, so only the delete can
	// explain its absence.
	require.Empty(t, drain(t, ls.ListObjectsOfType(resources.RT_CHUNK)))
	require.Empty(t, drain(t, ls.ListColouredResources(resources.RT_SNAPSHOT)))
	pes := drain(t, ls.ListPackfileEntries())
	require.Len(t, pes, 1)
	require.Equal(t, objects.MAC{0x10}, pes[0].Packfile)
}

func TestLegacyDeserializeMalformed(t *testing.T) {
	mt := testMetadata()
	badConf := []byte{0x05, 'a'} // key length larger than the payload

	cases := []struct {
		name    string
		entries func(s *legacyStream)
		fail    map[string]error
		v100    bool // also valid for the v1.0.0 decoder
		wantErr string
	}{
		{"delete wrong length", func(s *legacyStream) { s.raw(ET_DELETE, 3, []byte{1, 2, 3}) }, nil, false, "delete entry wrong length"},
		{"delete invalid type", func(s *legacyStream) {
			s.entry(ET_DELETE, (&DeleteEntry{Type: ET_CONFIGURATION}).ToBytes())
		}, nil, false, "invalid delete Type"},
		{"delta wrong length", func(s *legacyStream) { s.raw(ET_LOCATIONS, 3, []byte{1, 2, 3}) }, nil, true, "delta entry wrong length"},
		{"coloured wrong length", func(s *legacyStream) { s.raw(ET_COLOURED, 3, []byte{1, 2, 3}) }, nil, true, "coloured entry wrong length"},
		{"packfile wrong length", func(s *legacyStream) { s.raw(ET_PACKFILE, 3, []byte{1, 2, 3}) }, nil, true, "packfile entry wrong length"},
		{"bad configuration", func(s *legacyStream) { s.entry(ET_CONFIGURATION, badConf) }, nil, true, "configuration entry"},
		{"put delta fails", func(s *legacyStream) {
			s.entry(ET_LOCATIONS, (&DeltaEntry{}).ToBytes())
		}, map[string]error{"PutDelta": errFault}, true, ""},
		{"put coloured fails", func(s *legacyStream) {
			s.entry(ET_COLOURED, (&ColouredEntry{}).ToBytes())
		}, map[string]error{"PutColoured": errFault}, true, ""},
		{"put packfile fails", func(s *legacyStream) {
			s.entry(ET_PACKFILE, (&PackfileEntry{}).ToBytes())
		}, map[string]error{"PutPackfile": errFault}, true, ""},
		{"configuration lookup fails", func(s *legacyStream) {
			s.entry(ET_CONFIGURATION, (&ConfigurationEntry{Key: "k"}).ToBytes())
		}, map[string]error{"GetConfiguration": errFault}, true, ""},
	}

	run := func(t *testing.T, v100 bool, entries func(*legacyStream), fail map[string]error, wantErr string) {
		s := &legacyStream{}
		if !v100 {
			s.header(mt.Parent)
		}
		entries(s)
		s.trailer(mt)

		ls, _ := faulty(t, fail)
		var err error
		if v100 {
			err = ls.deserializeFromStreamv100(bytes.NewReader(s.Bytes()))
		} else {
			err = ls.deserializeFromStream(bytes.NewReader(s.Bytes()))
		}
		require.Error(t, err)
		if fail != nil {
			require.ErrorIs(t, err, errFault)
		}
		if wantErr != "" {
			require.Contains(t, err.Error(), wantErr)
		}
	}

	for _, tc := range cases {
		t.Run(tc.name+"/v110", func(t *testing.T) { run(t, false, tc.entries, tc.fail, tc.wantErr) })
		if tc.v100 {
			t.Run(tc.name+"/v100", func(t *testing.T) { run(t, true, tc.entries, tc.fail, tc.wantErr) })
		}
	}
}

func TestLegacyMergeState(t *testing.T) {
	newStream := func() []byte {
		de := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{0x01}, Location: Location{Packfile: objects.MAC{0x10}}}
		pe := PackfileEntry{Packfile: objects.MAC{0x10}, StateID: objects.MAC{0x20}, Timestamp: time.Unix(0, 1)}
		s := (&legacyStream{}).header(testMetadata().Parent)
		s.entry(ET_LOCATIONS, de.ToBytes()).entry(ET_PACKFILE, pe.ToBytes()).trailer(testMetadata())
		return s.Bytes()
	}
	stateID := objects.MAC{0x20}

	t.Run("merges and publishes", func(t *testing.T) {
		ls, _ := newLegacy(t)
		require.NoError(t, ls.MergeState(stateID, bytes.NewReader(newStream()), legacyV110))

		has, err := ls.HasState(stateID)
		require.NoError(t, err)
		require.True(t, has)
		require.Len(t, drain(t, ls.ListObjectsOfType(resources.RT_OBJECT)), 1)

		states, err := ls.GetStates()
		require.NoError(t, err)
		require.Len(t, states, 1)
		mt, err := MetadataFromBytes(states[stateID])
		require.NoError(t, err)
		requireSameMetadata(t, testMetadata(), *mt)

		// Already merged: a no-op that does not even read the stream.
		require.NoError(t, ls.MergeState(stateID, errReader{t}, legacyV110))

		require.NoError(t, ls.DelState(stateID))
		has, err = ls.HasState(stateID)
		require.NoError(t, err)
		require.False(t, has)
	})

	t.Run("v100", func(t *testing.T) {
		ls, _ := newLegacy(t)
		require.NoError(t, ls.MergeState(stateID, buildV100Stream(t), legacyV100))
		has, err := ls.HasState(stateID)
		require.NoError(t, err)
		require.True(t, has)
	})

	t.Run("corrupted stream is not published", func(t *testing.T) {
		ls, _ := newLegacy(t)
		stream := newStream()
		require.Error(t, ls.MergeState(stateID, bytes.NewReader(stream[:len(stream)-1]), legacyV110))
		has, err := ls.HasState(stateID)
		require.NoError(t, err)
		require.False(t, has)
	})

	t.Run("HasState error", func(t *testing.T) {
		ls, _ := faulty(t, map[string]error{"HasState": errFault})
		require.ErrorIs(t, ls.MergeState(stateID, errReader{t}, legacyV110), errFault)
	})

	t.Run("PutState error", func(t *testing.T) {
		ls, _ := faulty(t, map[string]error{"PutState": errFault})
		require.ErrorIs(t, ls.MergeState(stateID, bytes.NewReader(newStream()), legacyV110), errFault)
	})
}

func TestLegacyInsertOrUpdateConfiguration(t *testing.T) {
	older := ConfigurationEntry{Key: "k", Value: []byte("old"), CreatedAt: time.Unix(100, 0)}
	newer := ConfigurationEntry{Key: "k", Value: []byte("new"), CreatedAt: time.Unix(200, 0)}

	value := func(t *testing.T, cache LegacyStateCache) string {
		raw, err := cache.GetConfiguration("k")
		require.NoError(t, err)
		ce, err := ConfigurationEntryFromBytes(raw)
		require.NoError(t, err)
		return string(ce.Value)
	}

	t.Run("newest wins regardless of order", func(t *testing.T) {
		for _, order := range [][]ConfigurationEntry{{older, newer}, {newer, older}} {
			ls, cache := newLegacy(t)
			for _, ce := range order {
				require.NoError(t, ls.insertOrUpdateConfiguration(ce))
			}
			require.Equal(t, "new", value(t, cache))
		}
	})

	t.Run("corrupted stored value", func(t *testing.T) {
		ls, cache := newLegacy(t)
		require.NoError(t, cache.PutConfiguration("k", []byte{0xFF}))
		require.Error(t, ls.insertOrUpdateConfiguration(newer))
	})

	t.Run("GetConfiguration error", func(t *testing.T) {
		ls, _ := faulty(t, map[string]error{"GetConfiguration": errFault})
		require.ErrorIs(t, ls.insertOrUpdateConfiguration(newer), errFault)
	})

	t.Run("PutConfiguration error on insert", func(t *testing.T) {
		ls, _ := faulty(t, map[string]error{"PutConfiguration": errFault})
		require.ErrorIs(t, ls.insertOrUpdateConfiguration(newer), errFault)
	})

	t.Run("PutConfiguration error on update", func(t *testing.T) {
		ls, fc := faulty(t, nil)
		require.NoError(t, ls.insertOrUpdateConfiguration(older))
		fc.fail = map[string]error{"PutConfiguration": errFault}
		require.ErrorIs(t, ls.insertOrUpdateConfiguration(newer), errFault)
	})
}

func TestLegacyListObjectsOfType(t *testing.T) {
	live := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{0x01}, Location: Location{Packfile: objects.MAC{0x10}}}
	orphan := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{0x02}, Location: Location{Packfile: objects.MAC{0x20}}}

	t.Run("skips deltas whose packfile is unknown", func(t *testing.T) {
		ls, _ := newLegacy(t)
		require.NoError(t, ls.PutDelta(&live))
		require.NoError(t, ls.PutDelta(&orphan))
		require.NoError(t, ls.PutPackfile(objects.MAC{0x99}, live.Location.Packfile))
		require.Equal(t, []DeltaEntry{live}, drain(t, ls.ListObjectsOfType(resources.RT_OBJECT)))
	})

	t.Run("early break", func(t *testing.T) {
		ls, _ := newLegacy(t)
		for i := range 3 {
			de := DeltaEntry{Type: resources.RT_OBJECT, Blob: objects.MAC{byte(i + 1)}, Location: Location{Packfile: objects.MAC{0x10}}}
			require.NoError(t, ls.PutDelta(&de))
		}
		require.NoError(t, ls.PutPackfile(objects.MAC{0x99}, objects.MAC{0x10}))
		n := 0
		for range ls.ListObjectsOfType(resources.RT_OBJECT) {
			n++
			break
		}
		require.Equal(t, 1, n)
	})

	t.Run("HasPackfile error", func(t *testing.T) {
		ls, _ := faulty(t, map[string]error{"HasPackfile": errFault})
		require.NoError(t, ls.PutDelta(&live))
		require.NoError(t, ls.PutDelta(&orphan))

		var errs int
		for de, err := range ls.ListObjectsOfType(resources.RT_OBJECT) {
			require.ErrorIs(t, err, errFault)
			require.Equal(t, DeltaEntry{}, de)
			errs++
		}
		require.Equal(t, 2, errs)

		for _, err := range ls.ListObjectsOfType(resources.RT_OBJECT) {
			require.Error(t, err)
			break
		}
	})

	t.Run("corrupted delta", func(t *testing.T) {
		ls, cache := newLegacy(t)
		require.NoError(t, cache.PutDelta(resources.RT_OBJECT, objects.MAC{0x03}, objects.MAC{0x30}, []byte{0xFF}))

		var errs int
		for de, err := range ls.ListObjectsOfType(resources.RT_OBJECT) {
			require.Error(t, err)
			require.Equal(t, DeltaEntry{}, de)
			errs++
		}
		require.Equal(t, 1, errs)

		for _, err := range ls.ListObjectsOfType(resources.RT_OBJECT) {
			require.Error(t, err)
			break
		}
	})

	t.Run("corrupted delta yields only its error", func(t *testing.T) {
		ls, cache := newLegacy(t)
		require.NoError(t, cache.PutDelta(resources.RT_OBJECT, objects.MAC{0x03}, objects.MAC{0x30}, []byte{0xFF}))
		// A packfile whose MAC is the zero value makes the fallthrough visible.
		require.NoError(t, ls.PutPackfile(objects.MAC{0x99}, objects.NilMac))

		var items, errs int
		for _, err := range ls.ListObjectsOfType(resources.RT_OBJECT) {
			if err != nil {
				errs++
			} else {
				items++
			}
		}
		require.Equal(t, 1, errs)
		require.Equal(t, 0, items)
	})
}

func TestLegacyListIteratorsCorruptAndBreak(t *testing.T) {
	ls, cache := newLegacy(t)
	for i := range 2 {
		require.NoError(t, cache.PutPackfile(objects.MAC{byte(i + 1)}, []byte{0xFF}))
		require.NoError(t, cache.PutColoured(resources.RT_OBJECT, objects.MAC{byte(i + 1)}, []byte{0xFF}))
	}

	var errs int
	for _, err := range ls.ListPackfileEntries() {
		require.Error(t, err)
		errs++
	}
	require.Equal(t, 2, errs)

	errs = 0
	for _, err := range ls.ListColouredResources(resources.RT_OBJECT) {
		require.Error(t, err)
		errs++
	}
	require.Equal(t, 2, errs)

	errs = 0
	for range ls.ListPackfileEntries() {
		errs++
		break
	}
	for range ls.ListColouredResources(resources.RT_OBJECT) {
		errs++
		break
	}
	require.Equal(t, 2, errs)
}
