package exclude

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

// The rule iterators must honour a consumer that stops early.
func TestIteratorsStopEarly(t *testing.T) {
	file := filepath.Join(t.TempDir(), "rules")
	require.NoError(t, os.WriteFile(file, []byte("a\nb\nc\n"), 0600))

	for name, seq := range map[string]func(func(string, error) bool){
		"array":  iterArray([]string{"a", "b", "c"}),
		"reader": iterReader(strings.NewReader("a\nb\nc\n")),
		"file":   iterFile(file),
	} {
		var got []string
		for line, err := range seq {
			require.NoError(t, err, name)
			got = append(got, line)
			break
		}
		require.Equal(t, []string{"a"}, got, name)
	}
}

func TestAddRulesFromFailingSources(t *testing.T) {
	errRead := errors.New("read failed")

	rs := NewRuleSet()
	err := rs.AddRulesFromReader(iotest.ErrReader(errRead))
	require.ErrorIs(t, err, errRead)
	require.Empty(t, rs.Rules)

	err = rs.AddRulesFromFile(filepath.Join(t.TempDir(), "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestIterReaderStripsCRLF(t *testing.T) {
	var got []string
	for line, err := range iterReader(strings.NewReader("*.o\r\n*.tmp\n")) {
		require.NoError(t, err)
		got = append(got, line)
	}
	require.Equal(t, []string{"*.o", "*.tmp"}, got)
}
