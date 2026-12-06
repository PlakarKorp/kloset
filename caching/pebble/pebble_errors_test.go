package pebble

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoopLogger(t *testing.T) {
	var l noopLoggerAndTracer

	// The logger must swallow everything, Fatalf included: pebble would
	// otherwise be able to kill the process from inside the cache.
	require.NotPanics(t, func() {
		l.Infof("info %d", 1)
		l.Errorf("error %d", 1)
		l.Fatalf("fatal %d", 1)
		l.Eventf(context.Background(), "event %d", 1)
	})
	require.False(t, l.IsTracingEnabled(context.Background()))
}

func TestNewInvalidDir(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0600))

	_, err := New(file, false)
	require.Error(t, err)
}

func TestNewLockedInProcess(t *testing.T) {
	dir := t.TempDir()
	c, err := New(dir, false)
	require.NoError(t, err)
	defer c.Close()

	_, err = New(dir, false)
	require.Error(t, err)
}

// TestNewInUse opens the cache from a child process: a lock held by another
// process (another plakar instance) must be reported as ErrInUse.
func TestNewInUse(t *testing.T) {
	if dir := os.Getenv("KLOSET_PEBBLE_HOLD_LOCK"); dir != "" {
		c, err := New(dir, false)
		if err != nil {
			fmt.Println("error:", err)
			os.Exit(1)
		}
		fmt.Println("ready")
		io.Copy(io.Discard, os.Stdin)
		c.Close()
		os.Exit(0)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestNewInUse$")
	cmd.Env = append(os.Environ(), "KLOSET_PEBBLE_HOLD_LOCK="+dir)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		stdin.Close()
		cmd.Wait()
	}()

	line, err := bufio.NewReader(stdout).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "ready\n", line)

	_, err = New(dir, false)
	require.ErrorIs(t, err, ErrInUse)
}

func TestDeleteOnCloseRemovesDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := New(dir, true)
	require.NoError(t, err)
	require.NoError(t, c.Put([]byte("k"), []byte("v")))
	require.NoError(t, c.Close())

	_, err = os.Stat(dir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReopenKeepsData(t *testing.T) {
	dir := t.TempDir()
	c, err := New(dir, false)
	require.NoError(t, err)

	b := c.NewBatch()
	require.NoError(t, b.Put([]byte("k"), []byte("v")))
	require.NoError(t, b.Commit())
	require.NoError(t, c.Close())

	c, err = New(dir, false)
	require.NoError(t, err)
	defer c.Close()
	got, err := c.Get([]byte("k"))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), got)
}

// An in-memory cache has nothing on disk: closing it with deleteOnClose must
// not remove anything from the filesystem.
func TestInMemoryDeleteOnCloseLeavesFilesystemAlone(t *testing.T) {
	cwd := t.TempDir()
	t.Chdir(cwd)
	victim := filepath.Join(cwd, "in-memory")
	require.NoError(t, os.Mkdir(victim, 0700))

	c, err := New("", true)
	require.NoError(t, err)
	require.NoError(t, c.Close())

	_, err = os.Stat(victim)
	require.NoError(t, err)
}
