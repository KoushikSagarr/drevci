package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/drevci/drev/internal/secrets"
	_ "modernc.org/sqlite"
)

func testSecretsCipher(t *testing.T) *secrets.Cipher {
	t.Helper()
	key := make([]byte, secrets.KeySizeBytes)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	c, err := secrets.NewCipher(key, secrets.DefaultKeyVersion)
	if err != nil {
		t.Fatalf("NewCipher: %v", err)
	}
	return c
}

func TestSQLite_Secrets_RoundTripUpdateAndCiphertextAtRest(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	c := testSecretsCipher(t)
	scope := SecretScope{OrgID: "org-1", Repo: "acme/web"}

	// Missing key fails closed
	if _, err := s.SetSecret(ctx, nil, scope, "API_TOKEN", "s3cr3t_val_1"); !errors.Is(err, secrets.ErrKeyNotConfigured) {
		t.Fatalf("expected ErrKeyNotConfigured, got %v", err)
	}
	if _, err := s.ResolveSecrets(ctx, nil, scope, nil); !errors.Is(err, secrets.ErrKeyNotConfigured) {
		t.Fatalf("expected ErrKeyNotConfigured on resolve, got %v", err)
	}

	// Create secret
	meta1, err := s.SetSecret(ctx, c, scope, "API_TOKEN", "s3cr3t_val_1")
	if err != nil {
		t.Fatalf("SetSecret create: %v", err)
	}
	if meta1.KeyVersion != secrets.DefaultKeyVersion {
		t.Errorf("KeyVersion = %d, want %d", meta1.KeyVersion, secrets.DefaultKeyVersion)
	}

	// Verify ciphertext is stored instead of plaintext
	var rawCipher, rawNonce []byte
	var keyVer int
	err = s.db.QueryRowContext(ctx, `SELECT ciphertext, nonce, key_version FROM secrets WHERE id = ?`, meta1.ID).Scan(&rawCipher, &rawNonce, &keyVer)
	if err != nil {
		t.Fatalf("raw SELECT: %v", err)
	}
	if bytes.Contains(rawCipher, []byte("s3cr3t_val_1")) {
		t.Fatal("plaintext secret found in database ciphertext column")
	}
	if len(rawNonce) == 0 || keyVer != secrets.DefaultKeyVersion {
		t.Errorf("unexpected nonce len=%d keyVer=%d", len(rawNonce), keyVer)
	}

	// Update preserves immutable ID and refreshes nonce
	meta2, err := s.SetSecret(ctx, c, scope, "API_TOKEN", "s3cr3t_val_2")
	if err != nil {
		t.Fatalf("SetSecret update: %v", err)
	}
	if meta2.ID != meta1.ID {
		t.Errorf("update changed secret ID: got %q, want %q", meta2.ID, meta1.ID)
	}

	var updatedNonce []byte
	_ = s.db.QueryRowContext(ctx, `SELECT nonce FROM secrets WHERE id = ?`, meta2.ID).Scan(&updatedNonce)
	if bytes.Equal(rawNonce, updatedNonce) {
		t.Error("expected fresh nonce on update")
	}

	// Resolve returns updated plaintext
	resolved, err := s.ResolveSecrets(ctx, c, scope, []string{"API_TOKEN"})
	if err != nil {
		t.Fatalf("ResolveSecrets: %v", err)
	}
	if resolved["API_TOKEN"] != "s3cr3t_val_2" {
		t.Errorf("resolved value mismatch")
	}

	// ListSecretNames returns metadata only with no plaintext
	list, err := s.ListSecretNames(ctx, scope)
	if err != nil {
		t.Fatalf("ListSecretNames: %v", err)
	}
	if len(list) != 1 || list[0].Name != "API_TOKEN" {
		t.Fatalf("unexpected list: %+v", list)
	}
	encoded, _ := json.Marshal(list)
	if strings.Contains(string(encoded), "s3cr3t_val_2") {
		t.Fatal("ListSecretNames JSON leaked secret plaintext")
	}
}

func TestSQLite_Secrets_ScopeIsolationPrecedenceAndDelete(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	c := testSecretsCipher(t)

	orgScope := SecretScope{OrgID: "org-1"}
	webScope := SecretScope{OrgID: "org-1", Repo: "acme/web"}
	apiScope := SecretScope{OrgID: "org-1", Repo: "acme/api"}
	otherOrgScope := SecretScope{OrgID: "org-2", Repo: "acme/web"}

	_, err = s.SetSecret(ctx, c, orgScope, "SHARED", "org-val")
	if err != nil {
		t.Fatalf("SetSecret org SHARED: %v", err)
	}
	_, err = s.SetSecret(ctx, c, orgScope, "ORG_ONLY", "org-only-val")
	if err != nil {
		t.Fatalf("SetSecret org ORG_ONLY: %v", err)
	}
	_, err = s.SetSecret(ctx, c, webScope, "SHARED", "web-override")
	if err != nil {
		t.Fatalf("SetSecret web SHARED: %v", err)
	}
	_, err = s.SetSecret(ctx, c, apiScope, "SHARED", "api-override")
	if err != nil {
		t.Fatalf("SetSecret api SHARED: %v", err)
	}

	// Repo scope sees repo override + org secret
	webResolved, err := s.ResolveSecrets(ctx, c, webScope, nil)
	if err != nil {
		t.Fatalf("ResolveSecrets web: %v", err)
	}
	if webResolved["SHARED"] != "web-override" || webResolved["ORG_ONLY"] != "org-only-val" {
		t.Fatalf("unexpected web resolution: %v", webResolved)
	}

	// Other repo sees its own override
	apiResolved, err := s.ResolveSecrets(ctx, c, apiScope, nil)
	if err != nil {
		t.Fatalf("ResolveSecrets api: %v", err)
	}
	if apiResolved["SHARED"] != "api-override" {
		t.Fatalf("unexpected api resolution: %v", apiResolved)
	}

	// Cross-org delete must fail with ErrSecretNotFound
	if err := s.DeleteSecret(ctx, otherOrgScope, "SHARED"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("expected ErrSecretNotFound on cross-org delete, got %v", err)
	}

	// Delete within exact scope removes repo override only
	if err := s.DeleteSecret(ctx, webScope, "SHARED"); err != nil {
		t.Fatalf("DeleteSecret web SHARED: %v", err)
	}
	webResolved, _ = s.ResolveSecrets(ctx, c, webScope, nil)
	if webResolved["SHARED"] != "org-val" {
		t.Fatalf("expected fallback to org-val after repo override delete, got %q", webResolved["SHARED"])
	}
}

func TestSQLite_Secrets_TamperAADAndUnsupportedKeyVersion(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	c := testSecretsCipher(t)
	cWrong := testSecretsCipher(t)
	scope := SecretScope{OrgID: "org-1", Repo: "acme/web"}

	meta, err := s.SetSecret(ctx, c, scope, "DB_PASS", "top-secret-db-pass")
	if err != nil {
		t.Fatalf("SetSecret: %v", err)
	}

	// Wrong key fails
	if _, err := s.ResolveSecrets(ctx, cWrong, scope, nil); !errors.Is(err, secrets.ErrDecryptionFailed) {
		t.Fatalf("expected ErrDecryptionFailed for wrong key, got %v", err)
	}

	// Moving ciphertext to another repo breaks AAD binding
	if _, err := s.db.ExecContext(ctx, `UPDATE secrets SET repo = 'acme/other' WHERE id = ?`, meta.ID); err != nil {
		t.Fatalf("move row: %v", err)
	}
	if _, err := s.ResolveSecrets(ctx, c, SecretScope{OrgID: "org-1", Repo: "acme/other"}, nil); !errors.Is(err, secrets.ErrDecryptionFailed) {
		t.Fatalf("expected ErrDecryptionFailed after repo move (AAD mismatch), got %v", err)
	}

	// Restore repo and simulate unsupported key version
	_, _ = s.db.ExecContext(ctx, `UPDATE secrets SET repo = 'acme/web', key_version = 99 WHERE id = ?`, meta.ID)
	if _, err := s.ResolveSecrets(ctx, c, scope, nil); !errors.Is(err, ErrUnsupportedSecretKeyVersion) {
		t.Fatalf("expected ErrUnsupportedSecretKeyVersion, got %v", err)
	}
}

func TestSQLite_Secrets_Validation(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	c := testSecretsCipher(t)

	for _, badName := range []string{"", "123BAD", "BAD-NAME", "BAD NAME"} {
		if _, err := s.SetSecret(ctx, c, SecretScope{}, badName, "val"); !errors.Is(err, ErrInvalidSecretName) {
			t.Errorf("name %q: expected ErrInvalidSecretName, got %v", badName, err)
		}
	}
	for _, badRepo := range []string{"no-slash", "../evil", "a/b/c", "a/ b"} {
		if _, err := s.SetSecret(ctx, c, SecretScope{Repo: badRepo}, "GOOD", "val"); !errors.Is(err, ErrInvalidSecretScope) {
			t.Errorf("repo %q: expected ErrInvalidSecretScope, got %v", badRepo, err)
		}
	}
}

func TestSQLite_Secrets_LegacyDBUpgrade(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_secrets.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE runs (
			id TEXT PRIMARY KEY,
			org_id TEXT DEFAULT '',
			pipeline_name TEXT NOT NULL,
			status TEXT NOT NULL,
			triggered_by TEXT NOT NULL,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
	`)
	rawDB.Close()
	if err != nil {
		t.Fatalf("seed legacy db: %v", err)
	}

	s, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open upgraded db: %v", err)
	}
	defer s.Close()

	c := testSecretsCipher(t)
	if _, err := s.SetSecret(context.Background(), c, SecretScope{}, "LEGACY_OK", "val"); err != nil {
		t.Fatalf("SetSecret on upgraded db: %v", err)
	}
}

func TestPostgres_Migration011_FileExistsAndValid(t *testing.T) {
	data, err := os.ReadFile("../../migrations/011_secrets.sql")
	if err != nil {
		t.Fatalf("ReadFile 011_secrets.sql: %v", err)
	}
	content := string(data)
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS secrets",
		"ciphertext BYTEA NOT NULL",
		"nonce BYTEA NOT NULL",
		"key_version INTEGER NOT NULL",
		"UNIQUE (org_id, repo, name)",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("migration 011 missing %q", want)
		}
	}
}
