package vfs_test

import (
	"io"
	iofs "io/fs"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	ptesting "github.com/PlakarKorp/kloset/testing"
	"github.com/stretchr/testify/require"
)

// symlinkNode is one entry of a test tree: a directory when both target and
// content are empty, a symlink when target is set, a file otherwise.
type symlinkNode struct {
	path    string
	target  string
	content string
	dir     bool
}

func dirNode(p string) symlinkNode           { return symlinkNode{path: p, dir: true} }
func fileNode(p, content string) symlinkNode { return symlinkNode{path: p, content: content} }
func linkNode(p, target string) symlinkNode  { return symlinkNode{path: p, target: target} }

func symlinkFilesystem(t *testing.T, nodes []symlinkNode) *vfs.Filesystem {
	t.Helper()

	repo := ptesting.GenerateRepository(t, nil, nil, nil)
	snap := ptesting.GenerateSnapshot(t, repo, nil,
		ptesting.WithGenerator(func(ch chan<- *connectors.Record) {
			for _, n := range nodes {
				name := path.Base(n.path)
				switch {
				case n.dir:
					ch <- connectors.NewRecord(n.path, "", objects.FileInfo{
						Lname: name, Lmode: os.ModeDir | 0755,
					}, nil, nil)
				case n.target != "":
					ch <- connectors.NewRecord(n.path, n.target, objects.FileInfo{
						Lname: name, Lmode: os.ModeSymlink | 0777,
					}, nil, nil)
				default:
					content := n.content
					ch <- connectors.NewRecord(n.path, "", objects.FileInfo{
						Lname: name, Lmode: 0644, Lsize: int64(len(content)),
					}, nil, func() (io.ReadCloser, error) {
						return io.NopCloser(strings.NewReader(content)), nil
					})
				}
			}
		}),
	)
	t.Cleanup(func() { snap.Close() })

	fs, err := snap.Filesystem()
	require.NoError(t, err)
	return fs
}

// symlinkTree:
//
//	/
//	/a/
//	/a/b/
//	/a/b/file          "file"
//	/a/b/rel        -> file
//	/a/b/dotrel     -> ./file
//	/a/b/up         -> ../c/target
//	/a/b/self       -> .
//	/a/b/parent     -> ..
//	/a/b/dangling   -> missing
//	/a/c/
//	/a/c/target        "target"
//	/a/abs          -> /a/b/file
//	/a/messy        -> /a/./b//file
//	/a/reldir       -> b
//	/a/updir        -> ../a/c
//	/a/chain1       -> chain2
//	/a/chain2       -> /a/chain3
//	/a/chain3       -> b/rel
//	/dirlnk         -> /a/b
//	/dirlnk2        -> dirlnk
//	/rootlnk        -> /
//	/dangledir      -> /nowhere
//	/x/
//	/x/y            -> /a
//	/x/z            -> y/b
//	/x/deep         -> ../dirlnk/up
//	/x/viaz         -> z/rel
//	/loop1          -> /loop2
//	/loop2          -> loop1
//	/selfloop       -> selfloop
//	/l/
//	/l/0 .. /l/7    -> chain of relative and absolute links to /a/b/file
var symlinkTree = []symlinkNode{
	dirNode("/"),
	dirNode("/a"),
	dirNode("/a/b"),
	fileNode("/a/b/file", "file"),
	linkNode("/a/b/rel", "file"),
	linkNode("/a/b/dotrel", "./file"),
	linkNode("/a/b/up", "../c/target"),
	linkNode("/a/b/self", "."),
	linkNode("/a/b/parent", ".."),
	linkNode("/a/b/dangling", "missing"),
	dirNode("/a/c"),
	fileNode("/a/c/target", "target"),
	linkNode("/a/abs", "/a/b/file"),
	linkNode("/a/messy", "/a/./b//file"),
	linkNode("/a/reldir", "b"),
	linkNode("/a/updir", "../a/c"),
	linkNode("/a/chain1", "chain2"),
	linkNode("/a/chain2", "/a/chain3"),
	linkNode("/a/chain3", "b/rel"),
	linkNode("/dirlnk", "/a/b"),
	linkNode("/dirlnk2", "dirlnk"),
	linkNode("/rootlnk", "/"),
	linkNode("/dangledir", "/nowhere"),
	dirNode("/x"),
	linkNode("/x/y", "/a"),
	linkNode("/x/z", "y/b"),
	linkNode("/x/deep", "../dirlnk/up"),
	linkNode("/x/viaz", "z/rel"),
	linkNode("/loop1", "/loop2"),
	linkNode("/loop2", "loop1"),
	linkNode("/selfloop", "selfloop"),
	dirNode("/l"),
	linkNode("/l/0", "1"),
	linkNode("/l/1", "/l/2"),
	linkNode("/l/2", "./3"),
	linkNode("/l/3", "../l/4"),
	linkNode("/l/4", "/l/5"),
	linkNode("/l/5", "6"),
	linkNode("/l/6", "/rootlnk/l/7"),
	linkNode("/l/7", "/dirlnk/rel"),
}

// TestGetEntryFollowResolves checks that GetEntry resolves symlinks like
// open(2): in any component of the path and as the final component, with
// relative targets taken from the directory holding the link.
func TestGetEntryFollowResolves(t *testing.T) {
	fs := symlinkFilesystem(t, symlinkTree)

	tests := []struct {
		name string
		open string
		want string
	}{
		{"plain file", "/a/b/file", "/a/b/file"},
		{"plain dir", "/a/b", "/a/b"},
		{"root", "/", "/"},

		// symlink as the final component
		{"relative same dir", "/a/b/rel", "/a/b/file"},
		{"relative dot", "/a/b/dotrel", "/a/b/file"},
		{"relative dotdot", "/a/b/up", "/a/c/target"},
		{"absolute", "/a/abs", "/a/b/file"},
		{"absolute unclean target", "/a/messy", "/a/b/file"},
		{"absolute to dir", "/dirlnk", "/a/b"},
		{"relative to dir", "/a/reldir", "/a/b"},
		{"relative dotdot to dir", "/a/updir", "/a/c"},
		{"to root", "/rootlnk", "/"},
		{"self is dir", "/a/b/self", "/a/b"},
		{"parent is dir", "/a/b/parent", "/a"},
		{"chain mixed", "/a/chain1", "/a/b/file"},
		{"chain to link to dir", "/dirlnk2", "/a/b"},
		{"long chain", "/l/0", "/a/b/file"},

		// symlinks in the middle of the path
		{"absolute dir link", "/dirlnk/file", "/a/b/file"},
		{"relative dir link", "/a/reldir/file", "/a/b/file"},
		{"relative dotdot dir link", "/a/updir/target", "/a/c/target"},
		{"link to link to dir", "/dirlnk2/file", "/a/b/file"},
		{"root link", "/rootlnk/a/b/file", "/a/b/file"},
		{"root link twice", "/rootlnk/rootlnk/a/c/target", "/a/c/target"},
		{"two dir links", "/x/y/b/file", "/a/b/file"},
		{"relative through dir link", "/x/z/file", "/a/b/file"},
		{"self repeated", "/a/b/self/self/self/file", "/a/b/file"},
		{"parent then down", "/a/b/parent/c/target", "/a/c/target"},
		{"parent repeated", "/a/b/parent/b/parent/b/file", "/a/b/file"},
		{"dir link to dir", "/x/y/reldir", "/a/b"},

		// symlinks both in the path and as the final component
		{"dir link then relative", "/dirlnk/rel", "/a/b/file"},
		{"dir link then absolute", "/x/y/abs", "/a/b/file"},
		{"dir links then chain", "/x/y/chain1", "/a/b/file"},
		{"relative dotdot via real dir", "/dirlnk/up", "/a/c/target"},
		{"relative dotdot via two links", "/x/z/up", "/a/c/target"},
		{"relative dotdot via root link", "/rootlnk/dirlnk/up", "/a/c/target"},
		{"target through dir link", "/x/deep", "/a/c/target"},
		{"target relative through link", "/x/viaz", "/a/b/file"},
		{"self link then relative", "/a/b/self/rel", "/a/b/file"},
		{"dir link then dir link", "/dirlnk/self", "/a/b"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, err := fs.GetEntry(tt.open)
			require.NoError(t, err)
			require.Equal(t, tt.want, e.Path())
			require.Zero(t, e.FileInfo.Lmode&os.ModeSymlink, "returned a symlink")
		})
	}
}

// TestGetEntryFollowErrors checks the paths open(2) would fail on.
func TestGetEntryFollowErrors(t *testing.T) {
	fs := symlinkFilesystem(t, symlinkTree)

	tests := []struct {
		name string
		open string
		want error // nil: any error
	}{
		{"missing", "/a/b/nope", iofs.ErrNotExist},
		{"missing below dir link", "/dirlnk/nope", iofs.ErrNotExist},
		{"dangling relative", "/a/b/dangling", iofs.ErrNotExist},
		{"dangling absolute", "/dangledir", iofs.ErrNotExist},
		{"below dangling", "/dangledir/file", iofs.ErrNotExist},
		{"below dangling via dir link", "/dirlnk/dangling/file", iofs.ErrNotExist},

		{"file as dir", "/a/b/file/x", nil},
		{"link to file as dir", "/a/abs/x", nil},

		{"loop", "/loop1", vfs.ErrLoop},
		{"loop in path", "/loop1/file", vfs.ErrLoop},
		{"self loop", "/selfloop", vfs.ErrLoop},
		{"self loop in path", "/selfloop/file", vfs.ErrLoop},
		{"loop through dir link", "/rootlnk/loop1", vfs.ErrLoop},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := fs.GetEntry(tt.open)
			require.Error(t, err)
			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
			}
		})
	}
}

// TestGetEntryFollowContent reads through a few resolved entries to check
// GetEntry returned the target, not just an entry with the right path.
func TestGetEntryFollowContent(t *testing.T) {
	fs := symlinkFilesystem(t, symlinkTree)

	tests := map[string]string{
		"/x/deep":            "target",
		"/x/z/rel":           "file",
		"/rootlnk/l/0":       "file",
		"/a/b/parent/b/file": "file",
	}

	for open, want := range tests {
		t.Run(open, func(t *testing.T) {
			e, err := fs.GetEntry(open)
			require.NoError(t, err)

			f, err := e.Open(fs)
			require.NoError(t, err)
			defer f.Close()

			got, err := io.ReadAll(f)
			require.NoError(t, err)
			require.Equal(t, want, string(got))
		})
	}
}

// TestGetEntryNoFollowKeepsLinks checks that GetEntryNoFollow does not
// resolve the final component.
func TestGetEntryNoFollowKeepsLinks(t *testing.T) {
	fs := symlinkFilesystem(t, symlinkTree)

	for _, p := range []string{"/a/abs", "/dirlnk", "/a/b/up", "/loop1", "/dangledir"} {
		t.Run(p, func(t *testing.T) {
			e, err := fs.GetEntryNoFollow(p)
			require.NoError(t, err)
			require.Equal(t, p, e.Path())
			require.NotZero(t, e.FileInfo.Lmode&os.ModeSymlink)
		})
	}
}
