/*
 * Copyright (c) 2021 Gilles Chehade <gilles@poolp.org>
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */

package storage

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/integration-sdk/location"
	"github.com/PlakarKorp/kloset/chunking"
	"github.com/PlakarKorp/kloset/compression"
	"github.com/PlakarKorp/kloset/encryption"
	"github.com/PlakarKorp/kloset/hashing"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/packfile"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/google/uuid"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

const VERSION string = "1.0.0"

func init() {
	versioning.Register(resources.RT_CONFIG, versioning.FromString(VERSION))
}

var ErrNotWritable = fmt.Errorf("storage is not writable")
var ErrNotReadable = fmt.Errorf("storage is not readable")
var ErrInvalidLocation = fmt.Errorf("invalid location")
var ErrInvalidMagic = fmt.Errorf("invalid magic")
var ErrInvalidVersion = fmt.Errorf("invalid version")
var ErrConfigurationTooLarge = fmt.Errorf("configuration too large")

// A configuration is under 1 KiB and is decoded before it is authenticated.
const maxConfigurationSize = 64 << 10

type (
	Mode            = integration.Mode
	StorageResource = integration.StorageResource
	StorageFlag     = integration.StorageFlag
	Range           = integration.Range
	Store           = integration.Store
	StoreFn         = integration.StoreFn
)

const (
	StorageResourceUndefined   = integration.StorageResourceUndefined
	StorageResourcePackfile    = integration.StorageResourcePackfile
	StorageResourceState       = integration.StorageResourceState
	StorageResourceLock        = integration.StorageResourceLock
	StorageResourceECCPackfile = integration.StorageResourceECCPackfile
	StorageResourceECCState    = integration.StorageResourceECCState

	ModeWrite = integration.ModeWrite
	ModeRead  = integration.ModeRead

	StorageHot = integration.StorageHot
)

type Configuration struct {
	Version      versioning.Version `msgpack:"-" json:"version"`
	Timestamp    time.Time          `json:"timestamp"`
	RepositoryID uuid.UUID          `json:"repository_id"`

	Packfile    packfile.Configuration     `json:"packfile"`
	Chunking    chunking.Configuration     `json:"chunking"`
	Hashing     hashing.Configuration      `json:"hashing"`
	Compression *compression.Configuration `json:"compression"`
	Encryption  *encryption.Configuration  `json:"encryption"`
}

func NewConfiguration() *Configuration {
	return &Configuration{
		Version:      versioning.FromString(VERSION),
		Timestamp:    time.Now(),
		RepositoryID: uuid.Must(uuid.NewRandom()),

		Packfile: *packfile.NewDefaultConfiguration(),
		Chunking: *chunking.NewDefaultConfiguration(),
		Hashing:  *hashing.NewDefaultConfiguration(),

		Compression: compression.NewDefaultConfiguration(),
		Encryption:  encryption.NewDefaultConfiguration(),
	}
}

// checkConfiguration refuses a nil Timestamp, on which msgpack v5.4.1 panics,
// and a length past the data, which it allocates (holds for a 64-bit int only).
func checkConfiguration(data []byte) error {
	dec := msgpack.NewDecoder(bytes.NewReader(data))
	n, err := dec.DecodeMapLen()
	if err != nil {
		return err
	}
	if n < 0 {
		return fmt.Errorf("configuration is not a map")
	}
	for range n {
		key, err := dec.DecodeString()
		if err != nil {
			return err
		}
		if key == "Timestamp" {
			if code, err := dec.PeekCode(); err == nil && code == msgpcode.Nil {
				return fmt.Errorf("configuration has a nil timestamp")
			}
		}
		if err := dec.Skip(); err != nil {
			return err
		}
	}
	return nil
}

func NewConfigurationFromBytes(version versioning.Version, data []byte) (*Configuration, error) {
	if len(data) > maxConfigurationSize {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", ErrConfigurationTooLarge, len(data), maxConfigurationSize)
	}
	if err := checkConfiguration(data); err != nil {
		return nil, err
	}

	var configuration Configuration
	err := msgpack.Unmarshal(data, &configuration)
	if err != nil {
		return nil, err
	}
	if err := configuration.validate(); err != nil {
		return nil, err
	}
	configuration.Version = version
	return &configuration, nil
}

func NewConfigurationFromWrappedBytes(data []byte) (*Configuration, error) {
	var configuration Configuration

	if len(data) < int(STORAGE_HEADER_SIZE)+int(STORAGE_FOOTER_SIZE) {
		return nil, io.ErrUnexpectedEOF
	}

	version := versioning.Version(binary.LittleEndian.Uint32(data[12:16]))

	data = data[:len(data)-int(STORAGE_FOOTER_SIZE)]
	data = data[STORAGE_HEADER_SIZE:]

	if len(data) > maxConfigurationSize {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", ErrConfigurationTooLarge, len(data), maxConfigurationSize)
	}
	if err := checkConfiguration(data); err != nil {
		return nil, err
	}

	err := msgpack.Unmarshal(data, &configuration)
	if err != nil {
		return nil, err
	}
	if err := configuration.validate(); err != nil {
		return nil, err
	}
	configuration.Version = version
	return &configuration, nil
}

func (c *Configuration) validate() error {
	if err := c.Hashing.Validate(); err != nil {
		return err
	}
	if err := c.Chunking.Validate(); err != nil {
		return err
	}
	if c.Encryption == nil {
		return nil
	}
	return c.Encryption.Validate()
}

func (c *Configuration) ToBytes() ([]byte, error) {
	return msgpack.Marshal(c)
}

func Register(name string, flags location.Flags, backend StoreFn) error {
	return integration.RegisterStore(name, flags, backend)
}

func Unregister(name string) error {
	return integration.UnregisterStore(name)
}

func Backends() []string {
	return integration.StoreBackends()
}

func New(ctx *kcontext.KContext, storeConfig map[string]string) (Store, error) {
	loc, ok := storeConfig["location"]
	if !ok {
		return nil, fmt.Errorf("missing location")
	}

	proto, loc, backend, flags, ok := integration.LookupStore(loc)
	if !ok {
		return nil, fmt.Errorf("backend '%s' does not exist", proto)
	}

	if flags&location.FLAG_LOCALFS != 0 {
		if !filepath.IsAbs(loc) {
			loc = filepath.Join(ctx.CWD, loc)
		}

		if proto == "fs" && strings.HasSuffix(loc, ".ptar") {
			storeConfig["location"] = "ptar://" + loc
			return New(ctx, storeConfig)
		}
	}
	storeConfig["location"] = proto + "://" + loc

	return backend(ctx, proto, storeConfig)
}

func Open(ctx *kcontext.KContext, storeConfig map[string]string) (Store, []byte, error) {
	store, err := New(ctx, storeConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %s\n", flag.CommandLine.Name(), err)
		return nil, nil, err
	}

	serializedConfig, err := store.Open(ctx)
	if err != nil {
		return nil, nil, err
	}

	return store, serializedConfig, nil
}

func Create(ctx *kcontext.KContext, storeConfig map[string]string, configuration []byte) (Store, error) {
	store, err := New(ctx, storeConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %s\n", flag.CommandLine.Name(), err)
		return nil, err
	}

	if err = store.Create(ctx, configuration); err != nil {
		return nil, err
	} else {
		return store, nil
	}
}
