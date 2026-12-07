package vfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"iter"
	"os"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/stretchr/testify/require"
)

// memStore is a minimal in-memory btree.Storer keyed by synthetic MACs.
type memStore struct {
	nodes  map[objects.MAC]*btree.Node[string, objects.MAC, objects.MAC]
	next   uint64
	getErr error
}

func newMemStore() *memStore {
	return &memStore{nodes: map[objects.MAC]*btree.Node[string, objects.MAC, objects.MAC]{}}
}

func (m *memStore) Get(p objects.MAC) (*btree.Node[string, objects.MAC, objects.MAC], error) {
	if m.getErr != nil {
		return nil, m.getErr
	}
	n, ok := m.nodes[p]
	if !ok {
		return nil, errors.New("no such node")
	}
	return n, nil
}

func (m *memStore) Update(p objects.MAC, n *btree.Node[string, objects.MAC, objects.MAC]) error {
	m.nodes[p] = n
	return nil
}

func (m *memStore) Put(n *btree.Node[string, objects.MAC, objects.MAC]) (objects.MAC, error) {
	m.next++
	var p objects.MAC
	binary.LittleEndian.PutUint64(p[:], m.next)
	m.nodes[p] = n
	return p, nil
}

func (m *memStore) Close() error { return nil }

func macOf(b byte) objects.MAC {
	var m objects.MAC
	m[0] = b
	return m
}

// treeFS returns a Filesystem whose VFS tree holds exactly keys (with the
// given MACs).  Only tree-only operations may be used on it: there is no
// repository behind it.
func treeFS(t *testing.T, keys map[string]objects.MAC) (*Filesystem, *memStore) {
	t.Helper()
	st := newMemStore()
	tree, err := btree.New[string, objects.MAC, objects.MAC](st, PathCmp, 50)
	require.NoError(t, err)
	for k, v := range keys {
		require.NoError(t, tree.Insert(k, v))
	}
	return &Filesystem{tree: tree}, st
}

func TestDetectUncleanImporterRootCleanRoot(t *testing.T) {
	fsc, _ := treeFS(t, map[string]objects.MAC{"/": macOf(1), "/data": macOf(2)})
	require.NoError(t, fsc.DetectUncleanImporterRoot("/data"))
	require.Nil(t, fsc.uncleanImporterRoot)
	require.False(t, fsc.isUncleanImporterRoot("/data"))
}

func TestDetectUncleanImporterRootNoShadow(t *testing.T) {
	// An unclean root whose shadow entry was never written: nothing to hide.
	fsc, _ := treeFS(t, map[string]objects.MAC{"/": macOf(1), "/data": macOf(2)})
	require.NoError(t, fsc.DetectUncleanImporterRoot("/data/"))
	require.Nil(t, fsc.uncleanImporterRoot)
}

func TestDetectUncleanImporterRootShadow(t *testing.T) {
	shadow := macOf(9)
	fsc, _ := treeFS(t, map[string]objects.MAC{
		"/":          macOf(1),
		"/data":      macOf(2),
		"/data/":     shadow,
		"/data/file": macOf(3),
	})
	require.NoError(t, fsc.DetectUncleanImporterRoot("/data/"))
	require.NotNil(t, fsc.uncleanImporterRoot)
	require.Equal(t, "/data/", fsc.uncleanImporterRoot.key)
	require.Equal(t, "/data", fsc.uncleanImporterRoot.parent)
	require.Equal(t, "data", fsc.uncleanImporterRoot.name)
	require.Equal(t, shadow, fsc.uncleanImporterRoot.mac)

	require.True(t, fsc.isUncleanImporterRoot("/data/"))
	require.False(t, fsc.isUncleanImporterRoot("/data"))

	// The shadow key is hidden from Pathnames, every real key is kept.
	var got []string
	for p, err := range fsc.Pathnames() {
		require.NoError(t, err)
		got = append(got, p)
	}
	require.ElementsMatch(t, []string{"/", "/data", "/data/file"}, got)
}

func TestDetectUncleanImporterRootFindError(t *testing.T) {
	fsc, st := treeFS(t, map[string]objects.MAC{"/": macOf(1)})
	// Drop the cached nodes so Find has to go to the failing store.
	fsc.tree, _ = btree.FromStorage[string, objects.MAC, objects.MAC](fsc.tree.Root, st, PathCmp, 50)
	st.getErr = errors.New("store failure")
	require.Error(t, fsc.DetectUncleanImporterRoot("/data/"))
	require.Nil(t, fsc.uncleanImporterRoot)
}

// Files("/") must hide the shadow key too.  With a tree holding only the
// shadow key, no entry is resolved at all.
func TestFilesSkipsUncleanImporterRoot(t *testing.T) {
	fsc, _ := treeFS(t, map[string]objects.MAC{"/data/": macOf(9)})
	require.NoError(t, fsc.DetectUncleanImporterRoot("/data/"))
	for e, err := range fsc.Files("/") {
		t.Fatalf("unexpected entry %v, %v", e, err)
	}
}

func dent(name string, mac objects.MAC) *Entry {
	return &Entry{
		ParentPath: "/data",
		FileInfo:   objects.FileInfo{Lname: name, Lmode: os.ModeDir | 0755},
		MAC:        mac,
	}
}

func seqOf(items ...any) iter.Seq2[*Entry, error] {
	return func(yield func(*Entry, error) bool) {
		for _, it := range items {
			var ok bool
			switch v := it.(type) {
			case *Entry:
				ok = yield(v, nil)
			case error:
				ok = yield(nil, v)
			}
			if !ok {
				return
			}
		}
	}
}

func collectNames(t *testing.T, s iter.Seq2[*Entry, error]) (names []string, errs []error) {
	t.Helper()
	for e, err := range s {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		names = append(names, e.FileInfo.Lname)
	}
	return
}

func TestSkipUncleanImporterRoot(t *testing.T) {
	shadow := macOf(9)
	other := macOf(7)
	errBoom := errors.New("boom")

	unclean := &uncleanImporterRoot{key: "/data/", parent: "/data", name: "data", mac: shadow}

	t.Run("no quirk passes through", func(t *testing.T) {
		fsc := &Filesystem{}
		names, _ := collectNames(t, fsc.skipUncleanImporterRoot("/data", seqOf(dent("data", shadow), dent("a", other))))
		require.Equal(t, []string{"data", "a"}, names)
	})

	t.Run("other directory passes through", func(t *testing.T) {
		fsc := &Filesystem{uncleanImporterRoot: unclean}
		names, _ := collectNames(t, fsc.skipUncleanImporterRoot("/elsewhere", seqOf(dent("data", shadow))))
		require.Equal(t, []string{"data"}, names)
	})

	t.Run("shadow skipped once, errors and look-alikes kept", func(t *testing.T) {
		fsc := &Filesystem{uncleanImporterRoot: unclean}
		in := seqOf(
			errBoom,
			dent("a", other),
			dent("data", other),  // same name, different MAC: a real directory
			dent("data", shadow), // the shadow: dropped
			dent("data", shadow), // only the first one is dropped
			dent("z", other),
		)
		names, errs := collectNames(t, fsc.skipUncleanImporterRoot("/data", in))
		require.Equal(t, []string{"a", "data", "data", "z"}, names)
		require.Equal(t, []error{errBoom}, errs)
	})

	t.Run("consumer break stops the source", func(t *testing.T) {
		fsc := &Filesystem{uncleanImporterRoot: unclean}
		pulled := 0
		src := func(yield func(*Entry, error) bool) {
			for _, n := range []string{"a", "b", "c"} {
				pulled++
				if !yield(dent(n, other), nil) {
					return
				}
			}
		}
		for range fsc.skipUncleanImporterRoot("/data", src) {
			break
		}
		require.Equal(t, 1, pulled)
	})
}

func TestIsEntryBelow(t *testing.T) {
	tests := []struct {
		parent, entry string
		want          bool
	}{
		{"/dir/", "/dir/a", true},
		{"/dir/", "/dir/a/b", false},
		{"/dir/", "/dir2/a", false},
		{"/dir/", "/other", false},
		{"/", "/a", true},
		{"/", "/a/b", false},
	}
	for _, tc := range tests {
		require.Equal(t, tc.want, isEntryBelow(tc.parent, tc.entry), "%q in %q", tc.entry, tc.parent)
	}
}

// dirpackOf frames entries as a dirpack payload, each with a distinct MAC.
func dirpackOf(t *testing.T, entries ...*Entry) []byte {
	t.Helper()
	var raw []byte
	for i, e := range entries {
		e.MAC = macOf(byte(i + 1))
		raw = append(raw, encodeDirpackEntry(t, e)...)
	}
	return raw
}

func fileIn(parent, name string) *Entry {
	return &Entry{ParentPath: parent, FileInfo: objects.FileInfo{Lname: name, Lmode: 0644}}
}

func TestDirpackEntriesIterWellFormed(t *testing.T) {
	raw := dirpackOf(t, fileIn("/data", "a"), fileIn("/data", "b"))

	var got []*Entry
	for e, err := range dirpackEntriesIter("/data", bytes.NewReader(raw)) {
		require.NoError(t, err)
		got = append(got, e)
	}
	require.Len(t, got, 2)
	require.Equal(t, "/data/a", got[0].Path())
	require.Equal(t, macOf(1), got[0].MAC)
	require.Equal(t, "/data/b", got[1].Path())
	require.Equal(t, macOf(2), got[1].MAC)
}

func TestDirpackEntriesIterEmpty(t *testing.T) {
	for e, err := range dirpackEntriesIter("/data", bytes.NewReader(nil)) {
		t.Fatalf("unexpected %v, %v", e, err)
	}
}

func TestDirpackEntriesIterStopsOnBreak(t *testing.T) {
	raw := dirpackOf(t, fileIn("/data", "a"), fileIn("/data", "b"))
	rd := bytes.NewReader(raw)
	n := 0
	for _, err := range dirpackEntriesIter("/data", rd) {
		require.NoError(t, err)
		n++
		break
	}
	require.Equal(t, 1, n)
	// the second record was not consumed
	require.Greater(t, rd.Len(), 0)
}

// Every truncation of a record must be reported, after the records that
// decoded fully.
func TestDirpackEntriesIterTruncated(t *testing.T) {
	first := dirpackOf(t, fileIn("/data", "a"))
	second := encodeDirpackEntry(t, fileIn("/data", "b"))

	cuts := map[string]int{
		"mid size":  3,                // type byte and half the size
		"mid body":  5 + 2,            // header and a couple of body bytes
		"mid mac":   len(second) - 10, // body complete, MAC cut short
		"type only": 1,                // lone type byte
	}
	for name, cut := range cuts {
		t.Run(name, func(t *testing.T) {
			raw := append(append([]byte{}, first...), second[:cut]...)
			var names []string
			var errs []error
			for e, err := range dirpackEntriesIter("/data", bytes.NewReader(raw)) {
				if err != nil {
					errs = append(errs, err)
					continue
				}
				names = append(names, e.FileInfo.Lname)
			}
			require.Equal(t, []string{"a"}, names)
			require.Len(t, errs, 1)
		})
	}
}

func TestDirpackEntriesIterRejectsInvalidEntry(t *testing.T) {
	raw := dirpackOf(t, fileIn("/data", "a"), fileIn("/data", ".."))
	var errs []error
	n := 0
	for _, err := range dirpackEntriesIter("/data", bytes.NewReader(raw)) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		n++
	}
	require.Equal(t, 1, n)
	require.Len(t, errs, 1)
	require.ErrorIs(t, errs[0], ErrMalformedEntry)
}

func TestDecodeDirpackMap(t *testing.T) {
	a := fileIn("/data", "a")
	a.ContentType = "text/plain" // already known: no object lookup
	raw := dirpackOf(t, a, &Entry{ParentPath: "/data", FileInfo: objects.FileInfo{Lname: "sub", Lmode: os.ModeDir | 0755}})

	fsc := &Filesystem{}
	m, err := fsc.decodeDirpackMap(bytes.NewReader(raw))
	require.NoError(t, err)
	require.Len(t, m, 2)
	require.Equal(t, "/data/a", m["a"].Path())
	require.Equal(t, macOf(1), m["a"].MAC)
	require.Equal(t, "text/plain", m["a"].ContentType)
	require.True(t, m["sub"].IsDir())
	require.Equal(t, macOf(2), m["sub"].MAC)

	m, err = fsc.decodeDirpackMap(bytes.NewReader(nil))
	require.NoError(t, err)
	require.Empty(t, m)
}

func TestDecodeDirpackMapTruncated(t *testing.T) {
	rec := encodeDirpackEntry(t, fileIn("/data", "a"))
	fsc := &Filesystem{}
	for _, cut := range []int{3, 7, len(rec) - 10} {
		_, err := fsc.decodeDirpackMap(bytes.NewReader(rec[:cut]))
		require.Error(t, err, "cut at %d", cut)
	}
}

// Errors on the underlying reader are propagated, not mistaken for the end.
func TestDirpackEntriesIterReaderError(t *testing.T) {
	errBoom := errors.New("boom")
	rd := io.MultiReader(bytes.NewReader(dirpackOf(t, fileIn("/data", "a"))), &errReader{errBoom})
	var errs []error
	for _, err := range dirpackEntriesIter("/data", rd) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	require.Len(t, errs, 1)
	require.ErrorIs(t, errs[0], errBoom)
	require.True(t, strings.Contains(errs[0].Error(), "failed to read"))
}

type errReader struct{ err error }

func (e *errReader) Read([]byte) (int, error) { return 0, e.err }

// A dirpack lists a single directory: an entry claiming another parent must
// be rejected.
func TestDirpackEntriesIterRejectsForeignParent(t *testing.T) {
	raw := dirpackOf(t, fileIn("/", "link"), fileIn("/link", "child"))
	var names []string
	var errs []error
	for e, err := range dirpackEntriesIter("/", bytes.NewReader(raw)) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		names = append(names, e.Path())
	}
	require.Equal(t, []string{"/link"}, names)
	require.Len(t, errs, 1)
	require.ErrorIs(t, errs[0], ErrMalformedEntry)
}

// integration/fs up to v1.1.7 recorded "/C:" as the parent of the root's
// children on windows; such dirpacks must keep listing.
func TestDirpackEntriesIterAcceptsWindowsBugParent(t *testing.T) {
	raw := dirpackOf(t, fileIn("/C:", "Users"), fileIn("/", "tmp"))
	var names []string
	for e, err := range dirpackEntriesIter("/", bytes.NewReader(raw)) {
		require.NoError(t, err)
		names = append(names, e.FileInfo.Lname)
	}
	require.Equal(t, []string{"Users", "tmp"}, names)
}
