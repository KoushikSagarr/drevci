package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	// EnvSecretsKey is the environment variable holding the standard Base64-encoded 32-byte AES-256 key.
	EnvSecretsKey = "DREV_SECRETS_KEY"

	// KeySizeBytes is the required raw key size for AES-256-GCM.
	KeySizeBytes = 32

	// DefaultKeyVersion is assigned to newly encrypted values.
	DefaultKeyVersion = 1
)

var (
	// ErrKeyNotConfigured is returned when a cryptographic operation is attempted without a configured key.
	ErrKeyNotConfigured = errors.New("secrets encryption key is not configured")
	// ErrInvalidKey is returned when DREV_SECRETS_KEY is malformed or has an invalid length.
	ErrInvalidKey = errors.New("invalid secrets encryption key")
	// ErrDecryptionFailed is returned when authenticated decryption fails.
	ErrDecryptionFailed = errors.New("secret decryption failed")
)

// EncryptedValue holds the components of an AES-256-GCM encrypted secret.
type EncryptedValue struct {
	KeyVersion int
	Nonce      []byte
	Ciphertext []byte
}

// Cipher provides AES-256-GCM authenticated encryption and decryption for secrets.
type Cipher struct {
	aead       cipher.AEAD
	keyVersion int
}

// LoadKeyFromEnv reads and validates DREV_SECRETS_KEY from the environment.
// If unset or empty, it returns (nil, nil) so callers can treat secrets as disabled.
// It never logs or includes the supplied key value in returned errors.
func LoadKeyFromEnv() (*Cipher, error) {
	raw := strings.TrimSpace(os.Getenv(EnvSecretsKey))
	if raw == "" {
		return nil, nil
	}
	return NewCipherFromBase64(raw, DefaultKeyVersion)
}

// NewCipherFromBase64 decodes a standard Base64-encoded 32-byte AES-256 key and returns a Cipher.
func NewCipherFromBase64(encoded string, keyVersion int) (*Cipher, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return nil, fmt.Errorf("%w: must be valid standard base64", ErrInvalidKey)
	}
	if len(key) != KeySizeBytes {
		return nil, fmt.Errorf("%w: expected %d bytes, got %d", ErrInvalidKey, KeySizeBytes, len(key))
	}
	return NewCipher(key, keyVersion)
}

// NewCipher constructs a Cipher from a raw 32-byte AES-256 key.
func NewCipher(key []byte, keyVersion int) (*Cipher, error) {
	if len(key) != KeySizeBytes {
		return nil, fmt.Errorf("%w: expected %d bytes, got %d", ErrInvalidKey, KeySizeBytes, len(key))
	}
	if keyVersion <= 0 {
		keyVersion = DefaultKeyVersion
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("initializing AES cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("initializing GCM: %w", err)
	}
	return &Cipher{
		aead:       aead,
		keyVersion: keyVersion,
	}, nil
}

// Encrypt encrypts plaintext with a fresh random nonce and optional associated data (AAD).
func (c *Cipher) Encrypt(plaintext, aad []byte) (*EncryptedValue, error) {
	if c == nil || c.aead == nil {
		return nil, ErrKeyNotConfigured
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generating nonce: %w", err)
	}
	ciphertext := c.aead.Seal(nil, nonce, plaintext, aad)
	return &EncryptedValue{
		KeyVersion: c.keyVersion,
		Nonce:      nonce,
		Ciphertext: ciphertext,
	}, nil
}

// Decrypt authenticates and decrypts enc using the provided associated data (AAD).
// On any authentication failure, it returns ErrDecryptionFailed and nil plaintext.
func (c *Cipher) Decrypt(enc *EncryptedValue, aad []byte) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, ErrKeyNotConfigured
	}
	if enc == nil {
		return nil, ErrDecryptionFailed
	}
	if len(enc.Nonce) != c.aead.NonceSize() {
		return nil, ErrDecryptionFailed
	}
	plaintext, err := c.aead.Open(nil, enc.Nonce, enc.Ciphertext, aad)
	if err != nil {
		return nil, ErrDecryptionFailed
	}
	return plaintext, nil
}
