package header

import (
	"bytes"
	"errors"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot/vfs"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/google/uuid"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

const VERSION = "1.0.0"

func init() {
	versioning.Register(resources.RT_SNAPSHOT, versioning.FromString(VERSION))
}

type Importer struct {
	Type      string `msgpack:"type" json:"type"`
	Origin    string `msgpack:"origin" json:"origin"`
	Directory string `msgpack:"directory" json:"directory"`
}

type Identity struct {
	Identifier uuid.UUID `msgpack:"identifier" json:"identifier"`
	PublicKey  []byte    `msgpack:"public_key" json:"public_key"`
}

type Class struct {
	Name        string  `msgpack:"name" json:"name"`
	Probability float64 `msgpack:"probability" json:"probability"`
}

type Classification struct {
	Analyzer string  `msgpack:"analyzer" json:"analyzer"`
	Classes  []Class `msgpack:"classes" json:"classes"`
}

type KeyValue struct {
	Key   string `msgpack:"key" json:"key"`
	Value string `msgpack:"value" json:"value"`
}

type Index struct {
	Name  string      `msgpack:"name" json:"name"`
	Type  string      `msgpack:"type" json:"type"`
	Value objects.MAC `msgpack:"value" json:"value"`
}

type VFS struct {
	Root   objects.MAC `msgpack:"root" json:"root"`
	Xattrs objects.MAC `msgpack:"xattrs" json:"xattrs"`
	Errors objects.MAC `msgpack:"errors" json:"errors"`
}

type Source struct {
	Importer Importer    `msgpack:"importer" json:"importer"`
	Context  []KeyValue  `msgpack:"context" json:"context"`
	VFS      VFS         `msgpack:"root" json:"root"`
	Indexes  []Index     `msgpack:"indexes" json:"indexes"`
	Summary  vfs.Summary `msgpack:"summary" json:"summary"`
}

func NewSource() Source {
	return Source{
		Importer: Importer{},
		Context:  []KeyValue{},
		VFS:      VFS{},
		Indexes:  []Index{},
		Summary:  vfs.Summary{},
	}
}

type Header struct {
	Version         versioning.Version `msgpack:"version" json:"version"`
	Identifier      objects.MAC        `msgpack:"identifier" json:"identifier"`
	Timestamp       time.Time          `msgpack:"timestamp" json:"timestamp"`
	Duration        time.Duration      `msgpack:"duration" json:"duration"`
	Identity        Identity           `msgpack:"identity" json:"identity"`
	Name            string             `msgpack:"name" json:"name"`
	Category        string             `msgpack:"category" json:"category"`
	Environment     string             `msgpack:"environment" json:"environment"`
	Perimeter       string             `msgpack:"perimeter" json:"perimeter"`
	Job             string             `msgpack:"job" json:"job"`
	Replicas        uint32             `msgpack:"replicas" json:"replicas"`
	Dataset         string             `msgpack:"dataset" json:"dataset"`
	DataClasses     []string           `msgpack:"data_classes" json:"data_classes"`
	Classifications []Classification   `msgpack:"classifications" json:"classifications"`
	Tags            []string           `msgpack:"tags" json:"tags"`
	Context         []KeyValue         `msgpack:"context" json:"context"`
	Sources         []Source           `msgpack:"sources" json:"sources"`
}

func NewHeader(name string, identifier objects.MAC) *Header {
	return &Header{
		Identifier:      identifier,
		Timestamp:       time.Now(),
		Version:         versioning.FromString(VERSION),
		Name:            name,
		Category:        "default",
		Environment:     "default",
		Perimeter:       "default",
		Job:             "default",
		Replicas:        1,
		DataClasses:     []string{},
		Classifications: []Classification{},
		Tags:            []string{},

		Identity: Identity{},

		//Sources: []Source{NewSource()},
		Sources: []Source{},
	}
}

// checkHeader refuses a nil timestamp, on which msgpack v5.4.1 panics,
// and a length past the data, which it allocates (holds for a 64-bit int only).
func checkHeader(serialized []byte) error {
	dec := msgpack.NewDecoder(bytes.NewReader(serialized))
	n, err := dec.DecodeMapLen()
	if err != nil {
		return err
	}
	if n < 0 {
		return errors.New("header is not a map")
	}
	for range n {
		key, err := dec.DecodeString()
		if err != nil {
			return err
		}
		if key == "timestamp" {
			if code, err := dec.PeekCode(); err == nil && code == msgpcode.Nil {
				return errors.New("header has a nil timestamp")
			}
		}
		if err := dec.Skip(); err != nil {
			return err
		}
	}
	return nil
}

func NewFromBytes(serialized []byte) (*Header, error) {
	if err := checkHeader(serialized); err != nil {
		return nil, err
	}

	var header Header
	if err := msgpack.Unmarshal(serialized, &header); err != nil {
		return nil, err
	} else {
		return &header, nil
	}
}

func (h *Header) Serialize() ([]byte, error) {
	if serialized, err := msgpack.Marshal(h); err != nil {
		return nil, err
	} else {
		return serialized, nil
	}
}

func (h *Header) SetContext(key, value string) {
	h.Context = append(h.Context, KeyValue{Key: key, Value: value})
}

func (h *Header) GetContext(key string) string {
	for _, kv := range h.Context {
		if kv.Key == key {
			return kv.Value
		}
	}
	return ""
}

func (h *Header) GetSource(idx int) *Source {
	if idx < 0 || idx >= len(h.Sources) {
		panic("invalid source index")
	}
	return &h.Sources[idx]
}

func (h *Header) GetIndexID() [32]byte {
	return h.Identifier
}

func (h *Header) GetIndexShortID() []byte {
	return h.Identifier[:4]
}

func (h *Header) HasTag(tag string) bool {
	for _, t := range h.Tags {
		if t == tag {
			return true
		}
	}
	return false
}

func ParseSortKeys(sortKeysStr string) ([]string, error) {
	if sortKeysStr == "" {
		return nil, nil
	}
	keys := strings.Split(sortKeysStr, ",")
	uniqueKeys := make(map[string]bool)
	validKeys := []string{}

	headerType := reflect.TypeOf(Header{})

	for _, key := range keys {
		key = strings.TrimSpace(key)
		lookupKey := key
		if strings.HasPrefix(key, "-") {
			lookupKey = key[1:]
		}
		if uniqueKeys[lookupKey] {
			return nil, errors.New("duplicate sort key: " + key)
		}
		uniqueKeys[lookupKey] = true

		if _, found := headerType.FieldByName(lookupKey); !found {
			return nil, errors.New("invalid sort key: " + key)
		}
		validKeys = append(validKeys, key)
	}

	return validKeys, nil
}

func SortHeaders(headers []Header, sortKeys []string) error {
	var err error
	sort.Slice(headers, func(i, j int) bool {
		for _, key := range sortKeys {
			switch key {
			case "Timestamp":
				if !headers[i].Timestamp.Equal(headers[j].Timestamp) {
					return headers[i].Timestamp.Before(headers[j].Timestamp)
				}
			case "-Timestamp":
				if !headers[i].Timestamp.Equal(headers[j].Timestamp) {
					return headers[i].Timestamp.After(headers[j].Timestamp)
				}
			case "Identifier":
				for k := 0; k < len(headers[i].Identifier); k++ {
					if headers[i].Identifier[k] != headers[j].Identifier[k] {
						return headers[i].Identifier[k] < headers[j].Identifier[k]
					}
				}
			case "-Identifier":
				for k := 0; k < len(headers[i].Identifier); k++ {
					if headers[i].Identifier[k] != headers[j].Identifier[k] {
						return headers[i].Identifier[k] > headers[j].Identifier[k]
					}
				}
			case "Version":
				if headers[i].Version != headers[j].Version {
					return headers[i].Version < headers[j].Version
				}
			case "-Version":
				if headers[i].Version != headers[j].Version {
					return headers[i].Version > headers[j].Version
				}

			case "Tags":
				// Compare Tags lexicographically, element by element
				for k := 0; k < len(headers[i].Tags) && k < len(headers[j].Tags); k++ {
					if headers[i].Tags[k] != headers[j].Tags[k] {
						return headers[i].Tags[k] < headers[j].Tags[k]
					}
				}
				if len(headers[i].Tags) != len(headers[j].Tags) {
					return len(headers[i].Tags) < len(headers[j].Tags)
				}
			case "-Tags":
				// Compare Tags lexicographically, element by element
				for k := 0; k < len(headers[i].Tags) && k < len(headers[j].Tags); k++ {
					if headers[i].Tags[k] != headers[j].Tags[k] {
						return headers[i].Tags[k] > headers[j].Tags[k]
					}
				}
				if len(headers[i].Tags) != len(headers[j].Tags) {
					return len(headers[i].Tags) > len(headers[j].Tags)
				}
			default:
				err = errors.New("invalid sort key: " + key)
				return false
			}
		}
		return false
	})
	return err
}
