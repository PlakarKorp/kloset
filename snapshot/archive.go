package snapshot

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/PlakarKorp/kloset/snapshot/vfs"
)

type ArchiveFormat = string

const (
	ArchiveTar     ArchiveFormat = "tar"
	ArchiveTarball               = "tarball"
	ArchiveZip                   = "zip"
)

var (
	ErrInvalidArchiveFormat = errors.New("unknown archive format")
	ErrNotADirectory        = errors.New("is not a directory")
	ErrXattrTooLarge        = errors.New("extended attribute too large")
)

// maxArchiveXattrSize bounds how much of an extended attribute Archive
// reads into memory for a PAX record.
const maxArchiveXattrSize = 64 << 20

type SourceArchiveTarget struct {
	sv     *SourceView
	paths  []string
	prefix string
}

func (sv *SourceView) NewSourceArchiveTarget(paths []string, prefixed bool) SourceArchiveTarget {
	var prefix string
	if prefixed {
		prefix = fmt.Sprintf("%d-%s", sv.sourceIndex, sv.Header().Importer.Type)
	}
	return SourceArchiveTarget{
		sv:     sv,
		paths:  paths,
		prefix: prefix,
	}
}

func (snap *Snapshot) Archive(w io.Writer, format ArchiveFormat, paths []string, rebase bool) error {
	hasNonRootPath := slices.ContainsFunc(paths, func(p string) bool { return path.Clean(p) != "/" })
	if len(snap.sourceViews) > 1 && hasNonRootPath {
		return fmt.Errorf("snapshot has multiple sources, use per-source archive")
	}
	var targets []SourceArchiveTarget
	for _, sv := range snap.sourceViews {
		targets = append(targets, sv.NewSourceArchiveTarget(paths, len(snap.sourceViews) > 1))
	}
	return snap.ArchiveSources(w, format, targets, rebase)
}

func (snap *Snapshot) ArchiveSources(w io.Writer, format ArchiveFormat, targets []SourceArchiveTarget, rebase bool) error {
	for _, target := range targets {
		if target.sv == nil {
			return fmt.Errorf("invalid target")
		}
		if target.sv.snapshot != snap {
			return fmt.Errorf("target source %d and snapshot mismatch", target.sv.sourceIndex)
		}
	}
	var outw io.Closer
	var archiveEntry func(string, *vfs.Entry, *vfs.Filesystem) (io.Writer, error)
	switch format {
	case ArchiveTarball:
		// wrap the outer writer with gzip
		gzipWriter := gzip.NewWriter(w)
		defer gzipWriter.Close()
		w = gzipWriter
		fallthrough
	case ArchiveTar:
		tarWriter := tar.NewWriter(w)
		outw = tarWriter
		archiveEntry = func(path string, entry *vfs.Entry, svfs *vfs.Filesystem) (io.Writer, error) {
			// ignore symlinks
			if entry.FileInfo.Mode()&fs.ModeSymlink != 0 {
				return nil, nil
			}
			// ignore non-regular files
			if !entry.FileInfo.Lmode.IsRegular() {
				return nil, nil
			}
			header, err := tar.FileInfoHeader(entry.Stat(), "")
			if err != nil {
				return nil, err
			}
			header.Name = path
			// Carry extended attributes the way GNU tar --xattrs and
			// bsdtar do, as SCHILY.xattr.<name> PAX records.
			for _, name := range entry.ExtendedAttributes {
				rd, err := entry.Xattr(svfs, name)
				if err != nil {
					return nil, fmt.Errorf("xattr %s: %w", name, err)
				}
				value, err := io.ReadAll(io.LimitReader(rd, maxArchiveXattrSize+1))
				if err != nil {
					return nil, fmt.Errorf("xattr %s: %w", name, err)
				}
				if len(value) > maxArchiveXattrSize {
					return nil, fmt.Errorf("xattr %s: %w", name, ErrXattrTooLarge)
				}
				if header.PAXRecords == nil {
					header.PAXRecords = make(map[string]string)
				}
				header.PAXRecords["SCHILY.xattr."+name] = string(value)
			}
			if err := tarWriter.WriteHeader(header); err != nil {
				return nil, err
			}
			if !entry.FileInfo.Lmode.IsRegular() {
				return nil, nil
			}
			return tarWriter, nil
		}
	case ArchiveZip:
		zipWriter := zip.NewWriter(w)
		outw = zipWriter
		archiveEntry = func(path string, entry *vfs.Entry, _ *vfs.Filesystem) (io.Writer, error) {
			if !entry.FileInfo.Lmode.IsRegular() {
				return nil, nil
			}
			header, err := zip.FileInfoHeader(entry.Stat())
			if err != nil {
				return nil, err
			}
			header.Name = path
			header.Method = zip.Deflate
			return zipWriter.CreateHeader(header)
		}
	default:
		return ErrInvalidArchiveFormat
	}

	for _, target := range targets {
		err := target.sv.archive(archiveEntry, &target, rebase)
		if err != nil {
			return err
		}
	}

	return outw.Close()
}

func (sv *SourceView) archive(archiveEntry func(string, *vfs.Entry, *vfs.Filesystem) (io.Writer, error), target *SourceArchiveTarget, rebase bool) error {
	svfs, err := sv.Filesystem()
	if err != nil {
		return err
	}
	ctx := sv.snapshot.AppContext()
	for i, p := range target.paths {
		err := svfs.WalkDir(p, func(entrypath string, e *vfs.Entry, err error) error {
			if err != nil {
				return err
			}

			if i%16 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}

			outpath := entrypath
			if rebase {
				outpath = strings.TrimPrefix(outpath, p)
			}
			outpath = strings.TrimLeft(outpath, "/")
			if outpath == "" {
				if e.IsDir() {
					outpath = "."
				} else {
					outpath = path.Base(entrypath)
				}
			}

			if target.prefix != "" {
				outpath = path.Join(target.prefix, outpath)
			}

			writer, err := archiveEntry(outpath, e, svfs)
			if err != nil {
				return fmt.Errorf("Failed to archive %s: %w", entrypath, err)
			}
			if writer == nil {
				return nil
			}

			fp, err := e.Open(svfs)
			if err != nil {
				return err
			}

			_, err = io.Copy(writer, fp)
			fp.Close()
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}
