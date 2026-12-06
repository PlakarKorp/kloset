package snapshot_test

import (
	"context"
	"io"
	"os"
	"path"
	"strings"

	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/snapshot"
)

// covWriter queues records and backs them up as one source on Close.
type covWriter struct {
	builder           *snapshot.Builder
	origin, typ, root string
	records           []*connectors.Record
}

func covNewWriter(builder *snapshot.Builder, origin, typ, root string) (*covWriter, error) {
	return &covWriter{builder: builder, origin: origin, typ: typ, root: root}, nil
}

func covCleanName(name string, fi *objects.FileInfo) string {
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	name = path.Clean(name)
	if fi.Lname == "" {
		fi.Lname = path.Base(name)
	}
	return name
}

func (w *covWriter) Mkdir(name string, fi objects.FileInfo) error {
	name = covCleanName(name, &fi)
	fi.Lmode |= os.ModeDir
	w.records = append(w.records, connectors.NewRecord(name, "", fi, nil, nil))
	return nil
}

func (w *covWriter) WriteFile(name string, fi objects.FileInfo, rd io.Reader) error {
	name = covCleanName(name, &fi)
	w.records = append(w.records, connectors.NewRecord(name, "", fi, nil, func() (io.ReadCloser, error) {
		return io.NopCloser(rd), nil
	}))
	return nil
}

func (w *covWriter) Symlink(target, name string, fi objects.FileInfo) error {
	name = covCleanName(name, &fi)
	fi.Lmode |= os.ModeSymlink
	w.records = append(w.records, connectors.NewRecord(name, target, fi, nil, nil))
	return nil
}

func (w *covWriter) Setxattr(name, attr string, kind objects.Attribute, rd io.Reader) error {
	name = covCleanName(name, &objects.FileInfo{})
	w.records = append(w.records, connectors.NewXattr(name, attr, kind, func() (io.ReadCloser, error) {
		return io.NopCloser(rd), nil
	}))
	return nil
}

func (w *covWriter) Fail(name string, err error) error {
	name = covCleanName(name, &objects.FileInfo{})
	w.records = append(w.records, connectors.NewError(name, err))
	return err
}

func (w *covWriter) Close() error {
	source, err := snapshot.NewSource(w.builder.AppContext(), &covImporter{w})
	if err != nil {
		return err
	}
	return w.builder.Backup(source)
}

type covImporter struct{ w *covWriter }

func (i *covImporter) Origin() string                  { return i.w.origin }
func (i *covImporter) Type() string                    { return i.w.typ }
func (i *covImporter) Root() string                    { return i.w.root }
func (i *covImporter) Flags() location.Flags           { return 0 }
func (i *covImporter) Ping(ctx context.Context) error  { return nil }
func (i *covImporter) Close(ctx context.Context) error { return nil }

func (i *covImporter) Import(ctx context.Context, records chan<- *connectors.Record, results <-chan *connectors.Result) (map[string]string, error) {
	defer close(records)
	for _, r := range i.w.records {
		records <- r
	}
	return nil, nil
}
