package secrets

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func testKeyBase64(t *testing.T) string {
	t.Helper()
	key := make([]byte, KeySizeBytes)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return base64.StdEncoding.EncodeToString(key)
}

func TestLoadKeyFromEnv(t *testing.T) {
	// Unset -> disabled (nil, nil)
	t.Setenv(EnvSecretsKey, "")
	c, err := LoadKeyFromEnv()
	if err != nil || c != nil {
		t.Fatalf("expected (nil, nil) when unset, got (%v, %v)", c, err)
	}

	// Nil cipher fails closed
	if _, err := c.Encrypt([]byte("data"), nil); !errors.Is(err, ErrKeyNotConfigured) {
		t.Fatalf("expected ErrKeyNotConfigured on Encrypt, got %v", err)
	}
	if _, err := c.Decrypt(&EncryptedValue{}, nil); !errors.Is(err, ErrKeyNotConfigured) {
		t.Fatalf("expected ErrKeyNotConfigured on Decrypt, got %v", err)
	}

	// Malformed base64 rejected without exposing value
	bad := "not!valid!base64!!!"
	t.Setenv(EnvSecretsKey, bad)
	_, err = LoadKeyFromEnv()
	if !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for bad base64, got %v", err)
	}
	if strings.Contains(err.Error(), bad) {
		t.Fatalf("error leaked supplied key material")
	}

	// Wrong length rejected
	short := base64.StdEncoding.EncodeToString([]byte("too-short"))
	t.Setenv(EnvSecretsKey, short)
	_, err = LoadKeyFromEnv()
	if !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for short key, got %v", err)
	}
	if strings.Contains(err.Error(), short) {
		t.Fatalf("error leaked supplied key material")
	}

	// Valid key loads
	t.Setenv(EnvSecretsKey, testKeyBase64(t))
	c, err = LoadKeyFromEnv()
	if err != nil || c == nil {
		t.Fatalf("expected valid cipher, got (%v, %v)", c, err)
	}
}

func TestCipher_EncryptDecryptRoundTripAndTamperRejection(t *testing.T) {
	c1, err := NewCipherFromBase64(testKeyBase64(t), 1)
	if err != nil {
		t.Fatalf("NewCipherFromBase64: %v", err)
	}
	c2, err := NewCipherFromBase64(testKeyBase64(t), 1)
	if err != nil {
		t.Fatalf("NewCipherFromBase64 c2: %v", err)
	}

	aad := []byte("secret-id:1|repo:acme/web")
	plaintexts := [][]byte{
		{},
		[]byte("x"),
		[]byte("boundary-sized-secret-value-0123456789abcdef"),
		bytes.Repeat([]byte("A"), 4096),
	}

	for _, pt := range plaintexts {
		enc1, err := c1.Encrypt(pt, aad)
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		enc2, err := c1.Encrypt(pt, aad)
		if err != nil {
			t.Fatalf("Encrypt 2: %v", err)
		}
		if bytes.Equal(enc1.Nonce, enc2.Nonce) {
			t.Fatal("expected distinct nonces for repeated encryption")
		}
		if enc1.KeyVersion != 1 {
			t.Errorf("KeyVersion = %d, want 1", enc1.KeyVersion)
		}

		got, err := c1.Decrypt(enc1, aad)
		if err != nil {
			t.Fatalf("Decrypt: %v", err)
		}
		if !bytes.Equal(got, pt) {
			t.Fatalf("decrypted plaintext mismatch")
		}

		// Tampered ciphertext rejected
		tampered := &EncryptedValue{
			KeyVersion: enc1.KeyVersion,
			Nonce:      append([]byte(nil), enc1.Nonce...),
			Ciphertext: append([]byte(nil), enc1.Ciphertext...),
		}
		tampered.Ciphertext[0] ^= 0xff
		if got, err := c1.Decrypt(tampered, aad); !errors.Is(err, ErrDecryptionFailed) || got != nil {
			t.Fatalf("expected ErrDecryptionFailed and nil plaintext for tampered ciphertext, got (%v, %v)", got, err)
		}

		// Wrong key rejected
		if got, err := c2.Decrypt(enc1, aad); !errors.Is(err, ErrDecryptionFailed) || got != nil {
			t.Fatalf("expected ErrDecryptionFailed for wrong key, got (%v, %v)", got, err)
		}

		// Wrong AAD rejected
		if got, err := c1.Decrypt(enc1, []byte("secret-id:1|repo:other/repo")); !errors.Is(err, ErrDecryptionFailed) || got != nil {
			t.Fatalf("expected ErrDecryptionFailed for wrong AAD, got (%v, %v)", got, err)
		}
	}
}
