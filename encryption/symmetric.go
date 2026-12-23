package encryption

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"fmt"
	"hash"
	"io"
	"math"
	"sync"

	siv "github.com/PlakarKorp/aes-gcm-siv"
	"github.com/PlakarKorp/kloset/hashing"
	aeskw "github.com/nickball/go-aes-key-wrap"
	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/pbkdf2"
	"golang.org/x/crypto/scrypt"
)

const (
	chunkSize          = 64 * 1024 // Size of each chunk for encryption/decryption
	DEFAULT_KDF        = "ARGON2ID"
	AESGCMSIVNonceSize = 12
	AESGCMSIV_OVERHEAD = AESGCMSIVNonceSize + aes.BlockSize
)

type Configuration struct {
	SubKeyAlgorithm string    `json:"subkey_algorithm"`
	DataAlgorithm   string    `json:"data_algorithm"`
	ChunkSize       int       `json:"chunk_size"`
	KDFParams       KDFParams `json:"KDF_params"`
	Canary          []byte    `json:"canary"`
}

type KDFParams struct {
	KDF            string          `json:"KDF"`
	Salt           []byte          `json:"salt"`
	Argon2idParams *Argon2idParams `msgpack:"argon2id,omitempty" json:"argon2id,omitempty"`
	ScryptParams   *ScryptParams   `msgpack:"scrypt,omitempty" json:"scrypt,omitempty"`
	Pbkdf2Params   *PBKDF2Params   `msgpack:"pbkdf2,omitempty" json:"pbkdf2,omitempty"`
}

func NewDefaultKDFParams(KDF string) (*KDFParams, error) {
	saltSize := uint32(16)
	salt := make([]byte, saltSize)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}

	switch KDF {
	case "ARGON2ID":
		return &KDFParams{
			KDF:  "ARGON2ID",
			Salt: salt,
			Argon2idParams: &Argon2idParams{
				SaltSize: saltSize,
				Time:     4,
				// from: https://pkg.go.dev/golang.org/x/crypto/argon2
				// [...] the memory parameter specifies the size of the memory in KiB.
				// For example memory=64*1024 sets the memory cost to ~64 MB
				Memory:  256 * 1024,
				Threads: 1,
				KeyLen:  32,
			},
		}, nil
	case "SCRYPT":
		return &KDFParams{
			KDF:  "SCRYPT",
			Salt: salt,
			ScryptParams: &ScryptParams{
				SaltSize: saltSize,
				N:        1 << 15,
				R:        8,
				P:        1,
				KeyLen:   32,
			},
		}, nil
	case "PBKDF2":
		return &KDFParams{
			KDF:  "PBKDF2",
			Salt: salt,
			Pbkdf2Params: &PBKDF2Params{
				SaltSize:   saltSize,
				Iterations: 100000,
				KeyLen:     32,
				Hashing:    "SHA256",
			},
		}, nil
	}
	return nil, fmt.Errorf("unsupported KDF: %s", KDF)
}

type Argon2idParams struct {
	SaltSize uint32
	Time     uint32
	Memory   uint32
	Threads  uint8
	KeyLen   uint32
}

type ScryptParams struct {
	SaltSize uint32
	N        int
	R        int
	P        int
	KeyLen   int
}

type PBKDF2Params struct {
	SaltSize   uint32
	Iterations int
	KeyLen     int
	Hashing    string
}

func NewConfiguration(hashing string) *Configuration {
	kdfParams, err := NewDefaultKDFParams(hashing)
	if err != nil {
		panic(err)
	}

	return &Configuration{
		SubKeyAlgorithm: "AES256-KW",
		DataAlgorithm:   "AES256-GCM-SIV",
		ChunkSize:       chunkSize,
		KDFParams:       *kdfParams,
	}
}

func NewDefaultConfiguration() *Configuration {
	return NewConfiguration(DEFAULT_KDF)
}

// Costs are capped at four times the defaults: the parameters are read
// before anything authenticates the configuration.
const (
	kdfKeyLen           = 32 // AES-256 and keyed BLAKE3 take nothing else
	kdfMinSaltLen       = 16 // PBKDF2 and scrypt panic on less in FIPS 140-only mode
	maxArgon2idTime     = 4 * 4
	maxArgon2idMemory   = 4 * 256 * 1024
	maxScryptN          = 4 * (1 << 15)
	maxScryptR          = 4 * 8
	maxScryptP          = 4 * 1
	maxPBKDF2Iterations = 4 * 100000
	maxChunkSize        = 4 * chunkSize
)

func (config *Configuration) Validate() error {
	if config.ChunkSize < 1 || config.ChunkSize > maxChunkSize {
		return fmt.Errorf("invalid encryption parameters: chunk size %d not in [1, %d]", config.ChunkSize, maxChunkSize)
	}
	return config.KDFParams.Validate()
}

// Validate refuses parameters DeriveKey cannot run or that exceed the caps.
func (params KDFParams) Validate() error {
	type bound struct {
		name          string
		val, min, max int64
	}
	var bounds []bound

	switch params.KDF {
	case "ARGON2ID":
		p := params.Argon2idParams
		if p == nil {
			return fmt.Errorf("missing %s parameters", params.KDF)
		}
		bounds = []bound{
			{"time", int64(p.Time), 1, maxArgon2idTime},
			{"memory", int64(p.Memory), 0, maxArgon2idMemory},
			{"threads", int64(p.Threads), 1, math.MaxUint8},
			{"key length", int64(p.KeyLen), kdfKeyLen, kdfKeyLen},
		}
	case "SCRYPT":
		p := params.ScryptParams
		if p == nil {
			return fmt.Errorf("missing %s parameters", params.KDF)
		}
		if p.N&(p.N-1) != 0 {
			return fmt.Errorf("invalid %s parameters: N %d is not a power of two", params.KDF, p.N)
		}
		bounds = []bound{
			{"N", int64(p.N), 2, maxScryptN},
			{"r", int64(p.R), 1, maxScryptR},
			{"p", int64(p.P), 1, maxScryptP},
			{"key length", int64(p.KeyLen), kdfKeyLen, kdfKeyLen},
		}
	case "PBKDF2":
		p := params.Pbkdf2Params
		if p == nil {
			return fmt.Errorf("missing %s parameters", params.KDF)
		}
		if hashing.GetHasher(p.Hashing) == nil {
			return fmt.Errorf("invalid %s parameters: unknown hash %q", params.KDF, p.Hashing)
		}
		bounds = []bound{
			{"iterations", int64(p.Iterations), 1, maxPBKDF2Iterations},
			{"key length", int64(p.KeyLen), kdfKeyLen, kdfKeyLen},
		}
	default:
		return fmt.Errorf("unsupported KDF: %s", params.KDF)
	}

	for _, b := range bounds {
		if b.val < b.min || b.val > b.max {
			return fmt.Errorf("invalid %s parameters: %s %d not in [%d, %d]", params.KDF, b.name, b.val, b.min, b.max)
		}
	}
	if params.KDF != "ARGON2ID" && len(params.Salt) < kdfMinSaltLen {
		return fmt.Errorf("invalid %s parameters: salt length %d below %d", params.KDF, len(params.Salt), kdfMinSaltLen)
	}
	return nil
}

// DeriveKey generates a secret from a passphrase using configured KDF parameters
func DeriveKey(params KDFParams, passphrase []byte) ([]byte, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}

	switch params.KDF {
	case "ARGON2ID":
		return argon2.IDKey(passphrase, params.Salt[:], params.Argon2idParams.Time, params.Argon2idParams.Memory, params.Argon2idParams.Threads, params.Argon2idParams.KeyLen), nil
	case "SCRYPT":
		return scrypt.Key(passphrase, params.Salt[:], params.ScryptParams.N, params.ScryptParams.R, params.ScryptParams.P, params.ScryptParams.KeyLen)
	case "PBKDF2":
		return pbkdf2.Key(passphrase, params.Salt[:], params.Pbkdf2Params.Iterations, params.Pbkdf2Params.KeyLen, func() hash.Hash { return hashing.GetHasher(params.Pbkdf2Params.Hashing) }), nil
	}
	return nil, fmt.Errorf("unsupported KDF: %s", params.KDF)
}

func DeriveCanary(config *Configuration, key []byte) ([]byte, error) {
	canary := make([]byte, 32)
	if _, err := rand.Read(canary); err != nil {
		return nil, err
	}

	rd, err := EncryptStream(config, key, bytes.NewReader(canary))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(rd)
}

func VerifyCanary(config *Configuration, key []byte) bool {
	rd, err := DecryptStream(config, key, io.NopCloser(bytes.NewReader(config.Canary)))
	if err != nil {
		return false
	}
	_, err = io.ReadAll(rd)
	return err == nil
}

func encryptSubkey_AES256_GCM(key []byte, subkey []byte) ([]byte, error) {
	// Encrypt the subkey with the main key using AES-GCM
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	// Generate a nonce for subkey encryption
	subkeyNonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(subkeyNonce); err != nil {
		return nil, err
	}

	// return block with nonce and encrypted subkey
	return append(subkeyNonce, gcm.Seal(nil, subkeyNonce, subkey, nil)...), nil
}

func encryptSubkey_AES256_KW(key []byte, subkey []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return aeskw.Wrap(block, subkey)
}

func EncryptSubkey(algorithm string, key []byte, subkey []byte) ([]byte, error) {
	switch algorithm {
	case "AES256-GCM":
		return encryptSubkey_AES256_GCM(key, subkey)
	case "AES256-KW":
		return encryptSubkey_AES256_KW(key, subkey)
	}
	return nil, fmt.Errorf("not implemented")
}

func decryptSubkey_AES256_GCM(key []byte, r io.Reader) ([]byte, error) {
	// Set up to decrypt the subkey from the input
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	// Read and decrypt the subkey
	subkeyNonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(r, subkeyNonce); err != nil {
		return nil, err
	}

	encSubkey := make([]byte, gcm.Overhead()+32) // GCM overhead for the 32-byte subkey
	if _, err := io.ReadFull(r, encSubkey); err != nil {
		return nil, err
	}

	subkey, err := gcm.Open(nil, subkeyNonce, encSubkey, nil)
	if err != nil {
		return nil, err
	}

	return subkey, nil
}

func decryptSubkey_AES256_KW(key []byte, r io.Reader) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}

	// 40 is the size of the wrapped key
	subkeyBlock := make([]byte, 40)
	if _, err := io.ReadFull(r, subkeyBlock); err != nil {
		return nil, err
	}

	return aeskw.Unwrap(block, subkeyBlock)
}

func DecryptSubkey(algorithm string, key []byte, r io.Reader) ([]byte, error) {
	switch algorithm {
	case "AES256-GCM":
		return decryptSubkey_AES256_GCM(key, r)
	case "AES256-KW":
		return decryptSubkey_AES256_KW(key, r)
	}
	return nil, fmt.Errorf("not implemented")
}

// Pool to recycle EncryptStream's buffers and avoid serialization on the heap lock.
var streamBufPool sync.Pool

func getStreamBuf(size int) *[]byte {
	if b, ok := streamBufPool.Get().(*[]byte); ok && cap(*b) >= size {
		return b
	}
	b := make([]byte, size)
	return &b
}

func putStreamBuf(b *[]byte) {
	streamBufPool.Put(b)
}

// EncryptStream encrypts a stream using AES-GCM with a random session-specific subkey
func EncryptStream(config *Configuration, key []byte, r io.Reader) (io.Reader, error) {
	if config.DataAlgorithm != "AES256-GCM-SIV" {
		return nil, fmt.Errorf("unsupported data encryption algorithm: %s", config.DataAlgorithm)
	}

	if r == nil {
		return nil, fmt.Errorf("reader is nil")
	}

	// Generate a random subkey for data encryption
	subkey := make([]byte, 32)
	if _, err := rand.Read(subkey); err != nil {
		return nil, err
	}

	subkeyBlock, err := EncryptSubkey(config.SubKeyAlgorithm, key, subkey)
	if err != nil {
		return nil, err
	}

	dataGCM, err := siv.NewGCM(subkey)
	if err != nil {
		return nil, err
	}

	// Set up the pipe for streaming encryption
	pr, pw := io.Pipe()

	// Start encryption in a goroutine
	go func() {
		defer pw.Close()

		// Write the encrypted subkey and both nonces to the output stream
		if _, err := pw.Write(subkeyBlock); err != nil {
			pw.CloseWithError(err)
			return
		}

		// Encrypt and write data chunks, each as nonce || ciphertext || tag
		//
		// Allocations below are done per stream and with the default
		// `config.ChunkSize' they are 64KiB each.  So use a pool to ensure
		// they do not serialize workers on the heap lock.
		chunkBuf := getStreamBuf(config.ChunkSize)
		defer putStreamBuf(chunkBuf)
		outBuf := getStreamBuf(config.ChunkSize + AESGCMSIV_OVERHEAD)
		defer putStreamBuf(outBuf)

		chunk := (*chunkBuf)[:config.ChunkSize]
		out := (*outBuf)[:AESGCMSIVNonceSize]
		nonce := out[:AESGCMSIVNonceSize]
		for {
			// Use ReadFull to read exactly chunkSize or less at EOF
			n, err := io.ReadFull(r, chunk)
			if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
				pw.CloseWithError(err)
				return
			}

			if n > 0 {
				if _, err := rand.Read(nonce); err != nil {
					pw.CloseWithError(err)
					return
				}

				frame := dataGCM.Seal(out, nonce, chunk[:n], nil)
				if _, err := pw.Write(frame); err != nil {
					pw.CloseWithError(err)
					return
				}
			}

			// Stop when EOF is reached
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return
			}
		}
	}()

	return pr, nil
}

type readCloserInternal struct {
	input  io.Closer
	reader io.ReadCloser
}

func (c *readCloserInternal) Read(p []byte) (int, error) { return c.reader.Read(p) }
func (c *readCloserInternal) Close() error               { c.reader.Close(); return c.input.Close() }

// DecryptStream decrypts a stream using AES-GCM with a random session-specific subkey
func DecryptStream(config *Configuration, key []byte, r io.ReadCloser) (io.ReadCloser, error) {
	if config.DataAlgorithm != "AES256-GCM-SIV" {
		return nil, fmt.Errorf("unsupported data encryption algorithm: %s", config.DataAlgorithm)
	}

	subkey, err := DecryptSubkey(config.SubKeyAlgorithm, key, r)
	if err != nil {
		return nil, err
	}

	// Set up AES-GCM for actual data decryption using the subkey
	dataGCM, err := siv.NewGCM(subkey)
	if err != nil {
		return nil, err
	}

	pr, pw := io.Pipe()

	// Start decryption in a goroutine
	go func() {
		defer pw.Close()

		// Each frame is nonce || ciphertext || tag, ChunkSize+AESGCMSIV_OVERHEAD
		// bytes except the last one, which may be shorter. The reader is free
		// to return frames in arbitrary fragments, so reassemble with ReadFull.
		buffer := make([]byte, config.ChunkSize+AESGCMSIV_OVERHEAD)

		// Open appends to its first argument, so give it a buffer with room
		// for a whole chunk instead of nil: with nil it allocates a new one
		// for every frame, which is one allocation the size of the stream
		// over a restore. Reusing it is safe because the pipe below blocks
		// until the reader has consumed what it was handed.
		plain := make([]byte, 0, config.ChunkSize)
		for {
			n, rerr := io.ReadFull(r, buffer)
			if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
				pw.CloseWithError(fmt.Errorf("failed to read encrypted chunk: %w", rerr))
				return
			}

			if n > 0 {
				if n < AESGCMSIV_OVERHEAD {
					pw.CloseWithError(fmt.Errorf("encrypted chunk too short: %d bytes", n))
					return
				}
				decryptedChunk, err := dataGCM.Open(plain[:0], buffer[:AESGCMSIVNonceSize], buffer[AESGCMSIVNonceSize:n], nil)
				if err != nil {
					pw.CloseWithError(err)
					return
				}
				if _, err := pw.Write(decryptedChunk); err != nil {
					pw.CloseWithError(err)
					return
				}
			}

			if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
				return
			}
		}
	}()

	return &readCloserInternal{input: r, reader: pr}, nil
}
