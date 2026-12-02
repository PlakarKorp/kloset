package snapshot

import (
	"github.com/PlakarKorp/kloset/snapshot/vfs"
)

// Deprecated: use SourceView.Filesystem
func (s *Snapshot) Filesystem() (*vfs.Filesystem, error) {
	return s.sourceViews[0].Filesystem()
}

// Deprecated: use SourceView.FilesystemWithCache
func (s *Snapshot) FilesystemWithCache() (*vfs.Filesystem, error) {
	return s.sourceViews[0].FilesystemWithCache()
}

func (sv *SourceView) Filesystem() (*vfs.Filesystem, error) {
	if sv.fs != nil {
		return sv.fs, nil
	}

	didx, err := sv.DirPack()
	if err != nil {
		return nil, err
	}

	src := sv.snapshot.Header.GetSource(sv.sourceIndex)
	v := src.VFS
	fs, err := vfs.NewFilesystem(sv.snapshot.repository, v.Root, v.Xattrs, v.Errors, didx)
	if err != nil {
		return nil, err
	}

	if err := fs.DetectUncleanImporterRoot(src.Importer.Directory); err != nil {
		return nil, err
	}

	sv.fs = fs
	return fs, nil
}

func (sv *SourceView) FilesystemWithCache() (*vfs.Filesystem, error) {
	if sv.fs != nil {
		return sv.fs, nil
	}

	didx, err := sv.DirPack()
	if err != nil {
		return nil, err
	}

	src := sv.snapshot.Header.GetSource(sv.sourceIndex)
	v := src.VFS
	fs, err := vfs.NewFilesystemWithCache(sv.snapshot.repository, v.Root, v.Xattrs, v.Errors, didx)
	if err != nil {
		return nil, err
	}

	if err := fs.DetectUncleanImporterRoot(src.Importer.Directory); err != nil {
		return nil, err
	}

	sv.fs = fs
	return fs, nil
}
