package classifier

import (
	"testing"

	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"github.com/stretchr/testify/require"
)

// writeCounter accepts `accept` writes then returns false, signalling it does
// not need more data.
type writeCounter struct {
	name   string
	accept int
	writes int
}

func (w *writeCounter) Name() string                  { return w.name }
func (w *writeCounter) File(*vfs.Entry) []string      { return nil }
func (w *writeCounter) Directory(*vfs.Entry) []string { return nil }
func (w *writeCounter) Finalize() []string            { return nil }
func (w *writeCounter) Write(buf []byte) bool {
	w.writes++
	return w.writes < w.accept
}

// withBackends swaps the global registry for the duration of the test.
func withBackends(t *testing.T, m map[string]func() Backend) {
	t.Helper()
	muBackends.Lock()
	saved := backends
	backends = m
	muBackends.Unlock()
	t.Cleanup(func() {
		muBackends.Lock()
		backends = saved
		muBackends.Unlock()
	})
}

type nopBackend struct{}

func (nopBackend) Processor(Backend, string) ProcessorBackend { return nil }
func (nopBackend) Close() error                               { return nil }

func TestRegisterDuplicate(t *testing.T) {
	withBackends(t, map[string]func() Backend{})

	factory := func() Backend { return nopBackend{} }
	require.NoError(t, Register("dup", factory))
	require.ErrorContains(t, Register("dup", factory), "already registered")
}

func TestNewClassifierBackendInitFailure(t *testing.T) {
	withBackends(t, map[string]func() Backend{
		"broken": func() Backend { return nil },
	})

	cf, err := NewClassifier(kcontext.NewKContext())
	require.ErrorContains(t, err, "broken")
	require.Nil(t, cf)
}

func TestProcessorWriteStopsAfterBackendDeclines(t *testing.T) {
	greedy := &writeCounter{name: "greedy", accept: 100}
	picky := &writeCounter{name: "picky", accept: 2}
	p := &Processor{backends: []ProcessorBackend{greedy, picky}, writeDone: map[string]struct{}{}}

	for range 5 {
		p.Write([]byte("data"))
	}

	require.Equal(t, 5, greedy.writes, "a backend that keeps accepting gets every buffer")
	require.Equal(t, 2, picky.writes, "a backend is not called again once it returned false")
}
