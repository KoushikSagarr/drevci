package store

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/drevci/drev/internal/secrets"
)

const (
	// MaxSecretNameLength is the maximum permitted length for a secret name.
	MaxSecretNameLength = 128
)

var (
	// ErrSecretNotFound indicates that a secret does not exist within the requested scope.
	ErrSecretNotFound = errors.New("secret not found")
	// ErrInvalidSecretName indicates that a secret name violates naming rules.
	ErrInvalidSecretName = errors.New("invalid secret name")
	// ErrInvalidSecretScope indicates that a secret org_id or repo scope is invalid.
	ErrInvalidSecretScope = errors.New("invalid secret scope")
	// ErrUnsupportedSecretKeyVersion indicates a stored secret uses an unsupported key version.
	ErrUnsupportedSecretKeyVersion = errors.New("unsupported secret key version")

	secretNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// SecretScope identifies the ownership boundary for a secret.
// OrgID is "" for single-tenant self-hosted deployments, or the organization ID for SaaS.
// Repo is "" for org/global-scoped secrets, or "owner/repo" for repository-scoped secrets.
type SecretScope struct {
	OrgID string
	Repo  string
}

// SecretMetadata contains safe, non-sensitive metadata about a stored secret.
// It never holds plaintext, ciphertext, or nonce bytes.
type SecretMetadata struct {
	ID         string    `json:"id"`
	OrgID      string    `json:"org_id,omitempty"`
	Repo       string    `json:"repo,omitempty"`
	Name       string    `json:"name"`
	KeyVersion int       `json:"key_version"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func validateSecretScope(scope SecretScope) (SecretScope, error) {
	orgID := strings.TrimSpace(scope.OrgID)
	repo := strings.TrimSpace(scope.Repo)

	if strings.ContainsAny(orgID, "\x00\r\n\t ") {
		return SecretScope{}, fmt.Errorf("%w: org_id contains invalid whitespace or control characters", ErrInvalidSecretScope)
	}
	if repo != "" {
		if strings.ContainsAny(repo, "\x00\r\n\t ") || strings.Contains(repo, "..") {
			return SecretScope{}, fmt.Errorf("%w: invalid repository scope", ErrInvalidSecretScope)
		}
		parts := strings.Split(repo, "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return SecretScope{}, fmt.Errorf("%w: repository scope must be owner/repo", ErrInvalidSecretScope)
		}
	}
	return SecretScope{OrgID: orgID, Repo: repo}, nil
}

func validateSecretName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > MaxSecretNameLength {
		return "", fmt.Errorf("%w: name must be 1-%d characters", ErrInvalidSecretName, MaxSecretNameLength)
	}
	if !secretNamePattern.MatchString(name) {
		return "", fmt.Errorf("%w: must match ^[A-Za-z_][A-Za-z0-9_]*$", ErrInvalidSecretName)
	}
	return name, nil
}

// buildSecretAAD produces a canonical, length-prefixed AAD binding a secret's
// ciphertext to its immutable ID, organization scope, repository scope, and name.
func buildSecretAAD(id string, scope SecretScope, name string) []byte {
	return []byte(fmt.Sprintf(
		"drev-secret:v1:%d:%s:%d:%s:%d:%s:%d:%s",
		len(id), id,
		len(scope.OrgID), scope.OrgID,
		len(scope.Repo), scope.Repo,
		len(name), name,
	))
}

func decryptStoredSecret(cipher *secrets.Cipher, id string, scope SecretScope, name string, keyVersion int, nonce, ciphertext []byte) (string, error) {
	if cipher == nil {
		return "", secrets.ErrKeyNotConfigured
	}
	if keyVersion != secrets.DefaultKeyVersion {
		return "", fmt.Errorf("%w: version %d", ErrUnsupportedSecretKeyVersion, keyVersion)
	}
	aad := buildSecretAAD(id, scope, name)
	pt, err := cipher.Decrypt(&secrets.EncryptedValue{
		KeyVersion: keyVersion,
		Nonce:      nonce,
		Ciphertext: ciphertext,
	}, aad)
	if err != nil {
		return "", err
	}
	return string(pt), nil
}
