package chunking

import (
	"strings"
	"testing"

	chunkers "github.com/PlakarKorp/go-cdc-chunkers"
)

func TestDefaultAlgorithm(t *testing.T) {
	expected := "fastcdc-v1.0.0"
	result := NewDefaultConfiguration().Algorithm

	if result != expected {
		t.Errorf("DefaultAlgorithm failed: expected %v, got %v", expected, result)
	}
}

func TestDefaultConfiguration(t *testing.T) {
	expected := &chunkers.ChunkerOpts{
		MinSize:    512 * 1024,
		NormalSize: 1 * 1024 * 1024,
		MaxSize:    8 * 1024 * 1024,
	}

	result := NewDefaultConfiguration()

	if int(result.MinSize) != expected.MinSize {
		t.Errorf("DefaultConfiguration MinSize failed: expected %v, got %v", expected.MinSize, result.MinSize)
	}
	if int(result.NormalSize) != expected.NormalSize {
		t.Errorf("DefaultConfiguration NormalSize failed: expected %v, got %v", expected.NormalSize, result.NormalSize)
	}
	if int(result.MaxSize) != expected.MaxSize {
		t.Errorf("DefaultConfiguration MaxSize failed: expected %v, got %v", expected.MaxSize, result.MaxSize)
	}
}

func TestConfigurationValidate(t *testing.T) {
	const kib, mib = 1024, 1024 * 1024

	testCases := []struct {
		name   string
		config Configuration
		reason string // empty when the configuration is valid
	}{
		{"Defaults", *NewDefaultConfiguration(), ""},
		{"FormerDefaults", Configuration{"FASTCDC", 64 * kib, 1 * mib, 4 * mib}, ""},
		{"Zeros", Configuration{"fastcdc-v1.0.0", 0, 0, 0}, ""},
		{"AtCaps", Configuration{"fastcdc-v1.0.0", 2 * mib, 4 * mib, 32 * mib}, ""},
		{"MinSizeAboveCap", Configuration{"fastcdc-v1.0.0", 2*mib + 1, 4 * mib, 32 * mib}, "min size 2097153"},
		{"NormalSizeAboveCap", Configuration{"fastcdc-v1.0.0", 2 * mib, 4*mib + 1, 32 * mib}, "normal size 4194305"},
		{"MaxSizeAboveCap", Configuration{"fastcdc-v1.0.0", 2 * mib, 4 * mib, 32*mib + 1}, "max size 33554433"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.config.Validate()
			if tc.reason == "" {
				if err != nil {
					t.Errorf("Validate failed: expected no error, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("Validate failed: expected an error with %q, got %v", tc.reason, err)
			}
		})
	}
}
