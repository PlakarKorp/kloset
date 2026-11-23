package vfs

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path"
	"strings"

	"golang.org/x/sync/singleflight"

	"github.com/PlakarKorp/kloset/btree"
	"github.com/PlakarKorp/kloset/caching/lru"
	"github.com/PlakarKorp/kloset/iterator"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/vmihailenco/msgpack/v5"
)

func init() {
	versioning.Register(resources.RT_VFS_BTREE, versioning.FromString(btree.BTREE_VERSION))
	versioning.Register(resources.RT_VFS_NODE, versioning.FromString(btree.NODE_VERSION))
}

var ErrLoop = errors.New("too many levels of symbolic links")

type Score struct {
	Key   string  `msgpack:"key" json:"key"`
	Value float64 `msgpack:"value" json:"value"`
}

type Classification struct {
	Analyzer string   `msgpack:"analyzer" json:"analyzer"`
	Classes  []string `msgpack:"classes" json:"classes"`
	Scores   []Score  `msgpack:"scores" json:"scores"`
}

type ExtendedAttribute struct {
	Name  string `msgpack:"name" json:"name"`
	Value []byte `msgpack:"value" json:"value"`
}

type CustomMetadata struct {
	Key   string `msgpack:"key" json:"key"`
	Value []byte `msgpack:"value" json:"value"`
}

type Filesystem struct {
	tree         *btree.BTree[string, objects.MAC, objects.MAC]
	xattrs       *btree.BTree[string, objects.MAC, objects.MAC]
	errors       *btree.BTree[string, objects.MAC, objects.MAC]
	dirpack      *btree.BTree[string, objects.MAC, objects.MAC]
	repo         *repository.Repository
	dirpackCache *lru.Cache[string, map[string]*Entry]
	dirpackSF    singleflight.Group

	uncleanImporterRoot *uncleanImporterRoot
}

func PathCmp(a, b string) int {
	da := strings.Count(a, "/")
	db := strings.Count(b, "/")

	if da > db {
		return 1
	}
	if da < db {
		return -1
	}
	return strings.Compare(a, b)
}

func isEntryBelow(parent, entry string) bool {
	if !strings.HasPrefix(entry, parent) {
		return false
	}
	if strings.Contains(entry[len(parent):], "/") {
		return false
	}
	return true
}

func NodeFromBytes(data []byte) (*btree.Node[string, objects.MAC, objects.MAC], error) {
	var node btree.Node[string, objects.MAC, objects.MAC]
	err := msgpack.Unmarshal(data, &node)
	return &node, err
}

func NewFilesystem(repo *repository.Repository, root, xattrs, errors objects.MAC, dirpackidx *btree.BTree[string, objects.MAC, objects.MAC]) (*Filesystem, error) {
	rd, err := repo.GetBlob(resources.RT_VFS_BTREE, root)
	if err != nil {
		return nil, err
	}

	fsstore := repository.NewRepositoryStore[string, objects.MAC](repo, resources.RT_VFS_NODE)
	tree, err := btree.Deserialize(rd, fsstore, PathCmp)
	if err != nil {
		return nil, err
	}

	rd, err = repo.GetBlob(resources.RT_XATTR_BTREE, xattrs)
	if err != nil {
		return nil, err
	}

	xstore := repository.NewRepositoryStore[string, objects.MAC](repo, resources.RT_XATTR_NODE)
	xtree, err := btree.Deserialize(rd, xstore, PathCmp)
	if err != nil {
		return nil, err
	}

	rd, err = repo.GetBlob(resources.RT_ERROR_BTREE, errors)
	if err != nil {
		return nil, err
	}

	errstore := repository.NewRepositoryStore[string, objects.MAC](repo, resources.RT_ERROR_NODE)
	errtree, err := btree.Deserialize(rd, errstore, strings.Compare)
	if err != nil {
		return nil, err
	}

	fs := &Filesystem{
		tree:    tree,
		xattrs:  xtree,
		errors:  errtree,
		dirpack: dirpackidx,
		repo:    repo,
	}

	return fs, nil
}

// PrefetchWindow is the number of records the backup warm stage batches
// before calling PrefetchDirs.
const PrefetchWindow = 2048

// XXX - until we do refacto to remove object resolve from ResolveEntry, ONLY CALL IN SUBCOMMAND BACKUP
func NewFilesystemWithCache(repo *repository.Repository, root, xattrs, errors objects.MAC, dirpackidx *btree.BTree[string, objects.MAC, objects.MAC]) (*Filesystem, error) {
	fs, err := NewFilesystem(repo, root, xattrs, errors, dirpackidx)
	if err != nil {
		return nil, err
	}
	// Up to three windows are live in the warm stage at once: one being
	// consumed, one queued in the ready channel and one being warmed.
	fs.dirpackCache = lru.New[string, map[string]*Entry](3*PrefetchWindow, nil)

	return fs, nil
}

func (fsc *Filesystem) lookup(entrypath string) (*Entry, error) {
	entrypath = path.Clean(entrypath)
	if !path.IsAbs(entrypath) {
		return nil, fs.ErrInvalid
	}

	csum, found, err := fsc.tree.Find(entrypath)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fs.ErrNotExist
	}

	return fsc.ResolveEntry(csum)
}

func (fsc *Filesystem) ResolveEntry(csum objects.MAC) (*Entry, error) {
	rd, err := fsc.repo.GetBlob(resources.RT_VFS_ENTRY, csum)
	if err != nil {
		return nil, err
	}

	bytes, err := io.ReadAll(rd)
	if err != nil {
		return nil, err
	}

	entry, err := EntryFromBytes(bytes)
	if err != nil {
		return nil, err
	}

	entry.MAC = csum

	if entry.HasObject() {
		rd, err := fsc.repo.GetBlob(resources.RT_OBJECT, entry.Object)
		if err != nil {
			return nil, err
		}

		bytes, err := io.ReadAll(rd)
		if err != nil {
			return nil, err
		}

		obj, err := objects.NewObjectFromBytes(bytes)
		if err != nil {
			return nil, err
		}

		entry.ResolvedObject = obj
	}

	return entry, nil
}

func (fsc *Filesystem) ResolveXattr(mac objects.MAC) (*Xattr, error) {
	rd, err := fsc.repo.GetBlob(resources.RT_XATTR_ENTRY, mac)
	if err != nil {
		return nil, err
	}

	bytes, err := io.ReadAll(rd)
	if err != nil {
		return nil, err
	}

	xattr, err := XattrFromBytes(bytes)
	if err != nil {
		return nil, err
	}

	rd, err = fsc.repo.GetBlob(resources.RT_OBJECT, xattr.Object)
	if err != nil {
		return nil, err
	}

	bytes, err = io.ReadAll(rd)
	if err != nil {
		return nil, err
	}

	xattr.ResolvedObject, err = objects.NewObjectFromBytes(bytes)
	return xattr, err
}

func (fsc *Filesystem) Open(path string) (fs.File, error) {
	entry, err := fsc.GetEntry(path)
	if err != nil {
		return nil, err
	}

	return entry.Open(fsc)
}

func (fsc *Filesystem) Stat(name string) (fs.FileInfo, error) {
	entry, err := fsc.GetEntry(name)
	if err != nil {
		return nil, err
	}
	return entry.FileInfo, nil
}

func (fsc *Filesystem) ReadDir(path string) ([]fs.DirEntry, error) {
	it, err := fsc.Children(path)
	if err != nil {
		return nil, err
	}

	var entries []fs.DirEntry
	for entry, err := range it {
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}

	return entries, nil
}

func (fsc *Filesystem) filesbelow(prefix string) iter.Seq2[*Entry, error] {
	return func(yield func(*Entry, error) bool) {
		err := fsc.WalkDir(prefix, func(path string, entry *Entry, err error) error {
			if err != nil {
				return err
			}
			if !yield(entry, nil) {
				return fs.SkipAll
			}
			return nil
		})
		if err != nil {
			yield(nil, err)
		}
	}
}

func (fsc *Filesystem) Files(prefix string) iter.Seq2[*Entry, error] {
	prefix = path.Clean(prefix)
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	if prefix != "/" {
		return fsc.filesbelow(prefix)
	}

	return func(yield func(*Entry, error) bool) {
		iter, err := fsc.tree.ScanAll()
		if err != nil {
			yield(nil, err)
			return
		}

		for iter.Next() {
			key, csum := iter.Current()
			if fsc.isUncleanImporterRoot(key) {
				continue
			}

			entry, err := fsc.ResolveEntry(csum)
			if err != nil {
				if !yield(nil, err) {
					return
				}
				continue
			}
			if !yield(entry, nil) {
				return
			}
		}
		if err := iter.Err(); err != nil {
			yield(nil, err)
			return
		}
	}
}

func (fsc *Filesystem) Pathnames() iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		iter, err := fsc.tree.ScanAll()
		if err != nil {
			yield("", err)
			return
		}

		for iter.Next() {
			path, _ := iter.Current()
			if fsc.isUncleanImporterRoot(path) {
				continue
			}

			if !yield(path, nil) {
				return
			}
		}

		if err := iter.Err(); err != nil {
			yield("", err)
			return
		}
	}
}

func (fsc *Filesystem) GetEntry(entrypath string) (*Entry, error) {
	return fsc.getEntry(entrypath, true)
}

func (fsc *Filesystem) GetEntryNoFollow(entrypath string) (*Entry, error) {
	return fsc.getEntry(entrypath, false)
}

func (fsc *Filesystem) getEntry(entrypath string, follow bool) (*Entry, error) {
	if !strings.HasPrefix(entrypath, "/") {
		entrypath = "/" + entrypath
	}

	entrypath = path.Clean(entrypath)
	if !path.IsAbs(entrypath) {
		return nil, fs.ErrInvalid
	}

	if follow {
		return fsc.getEntryFollow(entrypath)
	}
	return fsc.getEntryNoFollow(entrypath)
}

// XXX - until we do refacto to remove object resolve from ResolveEntry
func (fsc *Filesystem) GetEntryForBackup(entrypath string) (*Entry, error) {
	return fsc.getEntryForBackup(entrypath)
}

func (fsc *Filesystem) getEntryForBackup(entrypath string) (*Entry, error) {
	if !strings.HasPrefix(entrypath, "/") {
		entrypath = "/" + entrypath
	}

	entrypath = path.Clean(entrypath)
	if !path.IsAbs(entrypath) {
		return nil, fs.ErrInvalid
	}

	if fsc.dirpack == nil || fsc.dirpackCache == nil {
		return fsc.getEntryNoFollow(entrypath)
	}

	parentPath := path.Dir(entrypath)
	base := path.Base(entrypath)

	// Fast path: if the prefetcher (or an earlier lookup) already warmed this
	// directory, serve from cache without entering the singleflight group.
	if m, exists := fsc.dirpackCache.Get(parentPath); exists {
		if entry, ok := m[base]; ok {
			return entry, nil
		}
		return nil, fs.ErrNotExist
	}

	v, err, _ := fsc.dirpackSF.Do(parentPath, func() (any, error) {
		if m, exists := fsc.dirpackCache.Get(parentPath); exists {
			return m, nil
		}
		return fsc.loadDirpackMap(parentPath)
	})
	if err != nil {
		return nil, err
	}
	m := v.(map[string]*Entry)

	if entry, ok := m[base]; ok {
		return entry, nil
	}
	return nil, fs.ErrNotExist
}

func (fsc *Filesystem) getEntryFollow(entrypath string) (*Entry, error) {
	// happy path: maybe the file just exists
	entry, err := fsc.getEntryNoFollow(entrypath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}

	if entry != nil && (entry.FileInfo.Lmode&os.ModeSymlink) == 0 {
		// we were lucky, we've found a non-symlink entry!
		return entry, nil
	}

	// slow path: no luck, either the file doesn't exist, and we have to
	// walk every component of the path there could be symlinks in the
	// middle, or the file exists but it's a symlink.
	//
	// NB: don't path.Clean() entry.SymlinkTarget!  We need to lazy
	// evaluate all the ".." components.
	if entry != nil {
		if path.IsAbs(entry.SymlinkTarget) {
			entrypath = entry.SymlinkTarget
		} else {
			entrypath = path.Dir(entrypath) + "/" + entry.SymlinkTarget
		}
		entry = nil // invalidate since we've found a symlink
	}

	var (
		components = strings.Split(entrypath, "/")
		current    = "/"
		limit      = 40 // arbitrary ELOOP limit
	)

	for len(components) > 0 {
		var c string
		c, components = components[0], components[1:] // pop first component
		if c == "" || c == "." {
			continue
		}

		next := path.Join(current, c)
		entry, err = fsc.getEntryNoFollow(next)
		if err != nil {
			return nil, err
		}

		if entry.FileInfo.Lmode&os.ModeSymlink == 0 {
			current = next
			continue
		}

		if limit--; limit == 0 {
			return nil, ErrLoop
		}

		if path.IsAbs(entry.SymlinkTarget) {
			current = "/"
		}
		components = append(strings.Split(entry.SymlinkTarget, "/"),
			components...)
		entry = nil // invalidate since we've found a symlink
	}

	if entry == nil {
		return fsc.getEntryNoFollow(current)
	}

	return entry, nil
}

func (fsc *Filesystem) getEntryNoFollow(entrypath string) (*Entry, error) {
	csum, found, err := fsc.tree.Find(entrypath)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fs.ErrNotExist
	}

	entry, err := fsc.ResolveEntry(csum)
	if err != nil {
		return nil, err
	}

	return entry, nil
}

// Low level routine that gives you an iterator of the frames of a
// dirpack. Prefer using higher level APIs.
// XXX: Code lifted from loadDirpackMapByMAC, some braver soul should merge all
// those codepaths at some point.
// The iterator aborts on any error, there is no point in going on.
func (fsc *Filesystem) LoadDirpackMapFrames(parentPath string) (iter.Seq2[[]byte, error], error) {
	objectMac, found, err := fsc.dirpack.Find(parentPath)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fs.ErrNotExist
	}

	buffer, err := fsc.repo.GetBlobBytes(resources.RT_OBJECT, objectMac)
	if err != nil {
		return nil, err
	}

	obj, err := objects.NewObjectFromBytes(buffer)
	if err != nil {
		return nil, err
	}

	var size int64
	for _, c := range obj.Chunks {
		size += int64(c.Length)
	}

	rd := NewObjectReader(fsc.repo, obj, size, 8<<20)
	return func(yield func([]byte, error) bool) {
		// This is a bit special, because we want to return the frame as-is, and
		// decode it as we go.
		// First read the header (type + size) and then the body, reassemble and
		// send to the consummer
		for {
			ret := make([]byte, 1+4)
			if _, err := io.ReadFull(rd, ret); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				yield(nil, err)
				return
			}

			var siz uint32
			if _, err := binary.Decode(ret[1:], binary.LittleEndian, &siz); err != nil {
				yield(nil, err)
				return
			}

			rest := make([]byte, siz)
			if _, err := io.ReadFull(rd, rest); err != nil {
				yield(nil, err)
				return
			}

			ret = append(ret, rest...)
			if !yield(ret, nil) {
				return
			}
		}
	}, nil
}

func (fsc *Filesystem) loadDirpackMap(parentPath string) (map[string]*Entry, error) {
	objectMac, found, err := fsc.dirpack.Find(parentPath)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fs.ErrNotExist
	}

	return fsc.loadDirpackMapByMAC(parentPath, objectMac)
}

// loadDirpackMapByMAC is loadDirpackMap with the dirpack object MAC already
// resolved; the prefetcher uses it to skip the redundant dirpack.Find since
// its cursor already yields the MAC alongside the path.
func (fsc *Filesystem) loadDirpackMapByMAC(parentPath string, objectMac objects.MAC) (map[string]*Entry, error) {
	buffer, err := fsc.repo.GetBlobBytes(resources.RT_OBJECT, objectMac)
	if err != nil {
		return nil, err
	}

	obj, err := objects.NewObjectFromBytes(buffer)
	if err != nil {
		return nil, err
	}

	var size int64
	for _, c := range obj.Chunks {
		size += int64(c.Length)
	}

	//rd := NewObjectReader(fsc.repo, obj, size, -1)
	rd := NewObjectReader(fsc.repo, obj, size, 8<<20)

	m, err := fsc.decodeDirpackMap(rd)
	if err != nil {
		return nil, err
	}

	_ = fsc.dirpackCache.Put(parentPath, m)

	return m, nil
}

// errMalformed is returned when a frame is malformed.
var errMalformed = errors.New("malformed dirpack frame")

// maxPayloadSize is the maximum accepted size for a frame.  It
// mirrors the maximum size for the serialized vfs entry.
const maxPayloadSize = 64 << 20

func (fsc *Filesystem) decodeDirpackMap(rd io.Reader) (map[string]*Entry, error) {
	cache := make(map[string]*Entry)
	for {
		_, siz, err := ReadDirPackHdr(rd)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}

		if siz < uint32(len(objects.MAC{})) {
			return nil, fmt.Errorf("%w: length %d shorter than its MAC", errMalformed, siz)
		}

		n := siz - uint32(len(objects.MAC{}))
		if n > maxPayloadSize {
			return nil, fmt.Errorf("%w: payload of %d bytes over %d", errMalformed, n, maxPayloadSize)
		}

		var entry Entry
		lrd := io.LimitReader(rd, int64(n))
		if err := msgpack.NewDecoder(lrd).Decode(&entry); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(rd, entry.MAC[:]); err != nil {
			return nil, err
		}

		// resolve object to extract content-type, nchunks and entropy
		if entry.GetContentType() == "" && entry.HasObject() {
			rd, err := fsc.repo.GetBlob(resources.RT_OBJECT, entry.Object)
			if err != nil {
				return nil, err
			}

			bytes, err := io.ReadAll(rd)
			if err != nil {
				return nil, err
			}

			obj, err := objects.NewObjectFromBytes(bytes)
			if err != nil {
				return nil, err
			}

			entry.ContentType = obj.ContentType
			entry.Entropy = obj.Entropy
			entry.Chunks = uint64(len(obj.Chunks))
		}

		cache[entry.Name()] = &entry
	}

	return cache, nil
}

func (fsc *Filesystem) Children(path string) (iter.Seq2[*Entry, error], error) {
	fp, err := fsc.GetEntry(path)
	if err != nil {
		return nil, err
	}

	if !fp.IsDir() {
		return nil, fs.ErrInvalid
	}

	return func(yield func(*Entry, error) bool) {
		it, err := fp.Getdents(fsc)
		if err != nil {
			yield(nil, err)
			return
		}
		for entry, err := range it {
			if !yield(entry, err) {
				return
			}
		}
	}, nil
}

func (fsc *Filesystem) IterNodes() iterator.Iterator[objects.MAC, *btree.Node[string, objects.MAC, objects.MAC]] {
	return fsc.tree.IterDFS()
}

func (fsc *Filesystem) XattrNodes() iterator.Iterator[objects.MAC, *btree.Node[string, objects.MAC, objects.MAC]] {
	return fsc.xattrs.IterDFS()
}

func (fsc *Filesystem) FileMacs() (iter.Seq2[objects.MAC, error], error) {
	iter, err := fsc.tree.ScanAll()
	if err != nil {
		return nil, err
	}

	return func(yield func(objects.MAC, error) bool) {
		for iter.Next() {
			_, csum := iter.Current()
			if err != nil {
				yield(objects.MAC{}, err)
				return
			}
			if !yield(csum, nil) {
				return
			}
		}
		if err := iter.Err(); err != nil {
			yield(objects.MAC{}, err)
			return
		}
	}, nil
}

// XXX
func (fsc *Filesystem) BTrees() (*btree.BTree[string, objects.MAC, objects.MAC], *btree.BTree[string, objects.MAC, objects.MAC], *btree.BTree[string, objects.MAC, objects.MAC]) {
	return fsc.tree, fsc.errors, fsc.xattrs
}
