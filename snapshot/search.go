package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"path"
	"regexp"
	"strings"

	"github.com/PlakarKorp/kloset/snapshot/vfs"
)

type SearchOpts struct {
	// file filters
	Recursive  bool
	Prefix     string // prefix directory
	Mimes      []string
	NameFilter string

	// pagination
	Offset int
	Limit  int
}

func matchmime(matches []string, target string) bool {
	if len(matches) == 0 {
		return true
	}

	// Drop the parameters, as the content-type index does.
	target, _, _ = strings.Cut(target, ";")
	t := strings.SplitN(target, "/", 2)

	for _, match := range matches {
		m := strings.SplitN(match, "/", 2)

		if m[0] != t[0] {
			continue
		}
		if len(m) == 1 || (len(t) == 2 && m[1] == t[1]) {
			return true
		}
	}
	return false
}

// nameFilter matches base names against a search pattern: the exact name, a
// glob, or a regular expression, whichever matches first.
type nameFilter struct {
	pattern string
	re      *regexp.Regexp
}

func newNameFilter(pattern string) *nameFilter {
	if pattern == "" {
		return nil
	}
	// A pattern that is not a valid regular expression may still be a valid
	// glob, so a compile error only disables the regexp arm.
	re, _ := regexp.Compile(pattern)
	return &nameFilter{pattern: pattern, re: re}
}

func (f *nameFilter) match(name string) bool {
	if f == nil || name == f.pattern {
		return true
	}
	if matched, err := path.Match(f.pattern, name); err == nil && matched {
		return true
	}
	return f.re != nil && f.re.MatchString(name)
}

func (sv *SourceView) visitmimes(ctx context.Context, opts *SearchOpts, names *nameFilter, yield func(*vfs.Entry, error) bool) bool {
	idx, err := sv.ContentTypeIdx()
	if err != nil {
		yield(nil, err)
		return false
	}
	if idx == nil {
		return true
	}

	fsp, err := sv.Filesystem()
	if err != nil {
		yield(nil, err)
		return false
	}

	for _, mime := range opts.Mimes {
		prefix := "/" + mime
		if !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}

		// XXX: to further optimize this routine we'd need a ScanGlob
		// method.  Basically what we're trying to do here is to
		// resolve globs like "application/*/prefix/*"
		it, err := idx.ScanFrom(prefix)
		if err != nil {
			yield(nil, err)
			return false
		}

		for it.Next() {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return false
			}

			p, mac := it.Current()

			if !strings.HasPrefix(p, prefix) {
				break
			}

			entry, err := fsp.ResolveEntry(mac)
			if err != nil {
				yield(nil, err)
				return false
			}
			entryPath := entry.Path()
			if !strings.HasPrefix(entryPath, opts.Prefix) {
				continue
			}

			if !names.match(path.Base(entryPath)) {
				continue
			}

			if !yield(entry, nil) {
				return false
			}
		}
		if err := it.Err(); err != nil {
			yield(nil, err)
			return false
		}
	}
	return true
}

func (sv *SourceView) visitfiles(ctx context.Context, opts *SearchOpts, names *nameFilter, yield func(*vfs.Entry, error) bool) bool {
	if opts.Recursive && len(opts.Mimes) > 0 {
		if _, ok := sv.ContentTypeIdxRoot(); ok {
			return sv.visitmimes(ctx, opts, names, yield)
		}
	}

	fsc, err := sv.Filesystem()
	if err != nil {
		yield(nil, err)
		return false
	}

	var it iter.Seq2[*vfs.Entry, error]
	if opts.Recursive {
		it = fsc.Files(opts.Prefix)
	} else {
		it, err = fsc.Children(opts.Prefix)
		if err != nil {
			yield(nil, err)
			return false
		}
	}

	for entry, err := range it {
		if err != nil {
			yield(nil, err)
			return false
		}

		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return false
		}

		entryPath := entry.Path()
		if !strings.HasPrefix(entryPath, opts.Prefix) {
			continue
		}

		if !matchmime(opts.Mimes, entry.GetContentType()) {
			continue
		}

		if !names.match(path.Base(entryPath)) {
			continue
		}

		if !yield(entry, nil) {
			return false
		}
	}
	return true
}

func visitfiles(ctx context.Context, snap *Snapshot, opts *SearchOpts, names *nameFilter) (iter.Seq2[*vfs.Entry, error], error) {
	return func(yield func(*vfs.Entry, error) bool) {
		isPrefixBased := len(opts.Prefix) > 0
		prefixFoundInSource := false
		for _, sv := range snap.sourceViews {
			if len(opts.Prefix) > 0 {
				hasPrefix, err := sv.hasPrefix(opts.Prefix)
				if err != nil {
					yield(nil, err)
					return
				}
				if !hasPrefix {
					continue
				}
				prefixFoundInSource = true
			}
			if !sv.visitfiles(ctx, opts, names, yield) {
				return
			}
		}
		if !prefixFoundInSource && isPrefixBased {
			yield(nil, fmt.Errorf("%s: %w", opts.Prefix, fs.ErrNotExist))
		}
	}, nil
}

// hasPrefix reports whether prefix exists in this source's filesystem.
func (sv *SourceView) hasPrefix(prefix string) (bool, error) {
	fsc, err := sv.Filesystem()
	if err != nil {
		return false, err
	}
	if _, err := fsc.GetEntry(prefix); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return true, nil
}

func (snap *Snapshot) Search(ctx context.Context, opts *SearchOpts) (iter.Seq2[*vfs.Entry, error], error) {
	if opts.Prefix != "" {
		opts.Prefix = path.Clean(opts.Prefix)
		if !strings.HasSuffix(opts.Prefix, "/") {
			opts.Prefix += "/"
		}
	}

	it, err := visitfiles(ctx, snap, opts, newNameFilter(opts.NameFilter))
	if err != nil {
		return nil, err
	}

	var n, m int
	return func(yield func(*vfs.Entry, error) bool) {
		for entry, err := range it {
			if err != nil {
				yield(nil, err)
				return
			}

			// eventually other filters on entry, e.g. size or pattern

			if opts.Recursive && entry.IsDir() {
				continue
			}

			if n++; opts.Offset != 0 && n <= opts.Offset {
				continue
			}
			if m++; opts.Limit != 0 && m > opts.Limit {
				return
			}
			if !yield(entry, nil) {
				return
			}
		}
	}, nil
}
