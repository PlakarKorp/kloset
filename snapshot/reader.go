package snapshot

import (
	"io"
	"io/fs"
	"os"
	"path"
)

func (sv *SourceView) NewReader(pathname string) (io.ReadCloser, error) {
	return NewReader(sv, pathname)
}

// Deprecated: this only looks up source 0, use SourceView.NewReader
func (snapshot *Snapshot) NewReader(pathname string) (io.ReadCloser, error) {
	return NewReader(snapshot.sourceViews[0], pathname)
}

func NewReader(sv *SourceView, pathname string) (io.ReadCloser, error) {
	pathname = path.Clean(pathname)

	fsc, err := sv.Filesystem()
	if err != nil {
		return nil, err
	}

	file, err := fsc.Open(pathname)
	if err != nil {
		return nil, err
	}

	if _, isdir := file.(fs.ReadDirFile); isdir {
		file.Close()
		return nil, os.ErrInvalid
	}
	return file, nil
}
