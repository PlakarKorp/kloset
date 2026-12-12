package chunking

import "fmt"

type Configuration struct {
	Algorithm  string `json:"algorithm"`   // Content-defined chunking algorithm (e.g., "rolling-hash", "fastcdc")
	MinSize    uint32 `json:"min_size"`    // Minimum chunk size
	NormalSize uint32 `json:"normal_size"` // Expected (average) chunk size
	MaxSize    uint32 `json:"max_size"`    // Maximum chunk size
}

const (
	minSize    = 512 * 1024
	normalSize = 1 * 1024 * 1024
	maxSize    = 8 * 1024 * 1024

	maxMinSize    = 4 * minSize
	maxNormalSize = 4 * normalSize
	maxMaxSize    = 4 * maxSize
)

func NewDefaultConfiguration() *Configuration {
	return &Configuration{
		Algorithm:  "fastcdc-v1.0.0",
		MinSize:    minSize,
		NormalSize: normalSize,
		MaxSize:    maxSize,
	}
}

func (c Configuration) Validate() error {
	bounds := []struct {
		name     string
		val, max uint32
	}{
		{"min size", c.MinSize, maxMinSize},
		{"normal size", c.NormalSize, maxNormalSize},
		{"max size", c.MaxSize, maxMaxSize},
	}

	for _, b := range bounds {
		if b.val > b.max {
			return fmt.Errorf("invalid chunking parameters: %s %d over %d",
				b.name, b.val, b.max)
		}
	}
	return nil
}
