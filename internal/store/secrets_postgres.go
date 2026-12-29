package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/drevci/drev/internal/secrets"
	"github.com/google/uuid"
)

// SetSecret encrypts and atomically creates or updates a secret within scope.
// Fails closed with secrets.ErrKeyNotConfigured when cipher is nil.
func (s *PostgresStore) SetSecret(ctx context.Context, cipher *secrets.Cipher, scope SecretScope, name, plaintext string) (*SecretMetadata, error) {
	if cipher == nil {
		return nil, secrets.ErrKeyNotConfigured
	}
	normScope, err := validateSecretScope(scope)
	if err != nil {
		return nil, err
	}
	normName, err := validateSecretName(name)
	if err != nil {
		return nil, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning set secret tx: %w", err)
	}
	defer tx.Rollback()

	var id string
	var createdAt time.Time
	err = tx.QueryRowContext(ctx,
		`SELECT id, created_at FROM secrets WHERE org_id = $1 AND repo = $2 AND name = $3 FOR UPDATE`,
		normScope.OrgID, normScope.Repo, normName,
	).Scan(&id, &createdAt)

	now := time.Now().UTC()
	isUpdate := true
	if errors.Is(err, sql.ErrNoRows) {
		id = uuid.NewString()
		createdAt = now
		isUpdate = false
	} else if err != nil {
		return nil, fmt.Errorf("looking up existing secret: %w", err)
	}

	aad := buildSecretAAD(id, normScope, normName)
	enc, err := cipher.Encrypt([]byte(plaintext), aad)
	if err != nil {
		return nil, err
	}

	if isUpdate {
		if _, err := tx.ExecContext(ctx, `
			UPDATE secrets
			SET ciphertext = $1, nonce = $2, key_version = $3, updated_at = $4
			WHERE id = $5 AND org_id = $6 AND repo = $7 AND name = $8`,
			enc.Ciphertext, enc.Nonce, enc.KeyVersion, now,
			id, normScope.OrgID, normScope.Repo, normName,
		); err != nil {
			return nil, fmt.Errorf("updating secret: %w", err)
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO secrets (id, org_id, repo, name, ciphertext, nonce, key_version, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
			id, normScope.OrgID, normScope.Repo, normName,
			enc.Ciphertext, enc.Nonce, enc.KeyVersion, createdAt, now,
		); err != nil {
			return nil, fmt.Errorf("inserting secret: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing set secret tx: %w", err)
	}

	return &SecretMetadata{
		ID:         id,
		OrgID:      normScope.OrgID,
		Repo:       normScope.Repo,
		Name:       normName,
		KeyVersion: enc.KeyVersion,
		CreatedAt:  createdAt,
		UpdatedAt:  now,
	}, nil
}

// DeleteSecret deletes a secret strictly within the given scope.
// Returns ErrSecretNotFound if no matching secret exists in that scope.
func (s *PostgresStore) DeleteSecret(ctx context.Context, scope SecretScope, name string) error {
	normScope, err := validateSecretScope(scope)
	if err != nil {
		return err
	}
	normName, err := validateSecretName(name)
	if err != nil {
		return err
	}

	res, err := s.db.ExecContext(ctx,
		`DELETE FROM secrets WHERE org_id = $1 AND repo = $2 AND name = $3`,
		normScope.OrgID, normScope.Repo, normName,
	)
	if err != nil {
		return fmt.Errorf("deleting secret: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("checking deleted secret count: %w", err)
	}
	if affected == 0 {
		return ErrSecretNotFound
	}
	return nil
}

// ListSecretNames returns safe metadata for secrets in the exact scope.
// It never returns ciphertext, nonce, or plaintext values.
func (s *PostgresStore) ListSecretNames(ctx context.Context, scope SecretScope) ([]SecretMetadata, error) {
	normScope, err := validateSecretScope(scope)
	if err != nil {
		return nil, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, org_id, repo, name, key_version, created_at, updated_at
		FROM secrets
		WHERE org_id = $1 AND repo = $2
		ORDER BY name ASC`,
		normScope.OrgID, normScope.Repo,
	)
	if err != nil {
		return nil, fmt.Errorf("listing secrets: %w", err)
	}
	defer rows.Close()

	var result []SecretMetadata
	for rows.Next() {
		var m SecretMetadata
		if err := rows.Scan(&m.ID, &m.OrgID, &m.Repo, &m.Name, &m.KeyVersion, &m.CreatedAt, &m.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scanning secret metadata: %w", err)
		}
		result = append(result, m)
	}
	return result, rows.Err()
}

// ResolveSecrets decrypts and returns secrets applicable to scope.
// If scope.Repo is non-empty, both org/global-scoped (repo = ”) and repo-scoped
// secrets are loaded, with repo-scoped values taking precedence over org/global ones.
// If names is non-empty, only the requested secret names are returned.
func (s *PostgresStore) ResolveSecrets(ctx context.Context, cipher *secrets.Cipher, scope SecretScope, names []string) (map[string]string, error) {
	if cipher == nil {
		return nil, secrets.ErrKeyNotConfigured
	}
	normScope, err := validateSecretScope(scope)
	if err != nil {
		return nil, err
	}

	var wanted map[string]struct{}
	if len(names) > 0 {
		wanted = make(map[string]struct{}, len(names))
		for _, n := range names {
			normName, err := validateSecretName(n)
			if err != nil {
				return nil, err
			}
			wanted[normName] = struct{}{}
		}
	}

	var rows *sql.Rows
	if normScope.Repo == "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, org_id, repo, name, ciphertext, nonce, key_version
			FROM secrets
			WHERE org_id = $1 AND repo = ''`,
			normScope.OrgID,
		)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, org_id, repo, name, ciphertext, nonce, key_version
			FROM secrets
			WHERE org_id = $1 AND (repo = '' OR repo = $2)
			ORDER BY CASE WHEN repo = '' THEN 0 ELSE 1 END ASC`,
			normScope.OrgID, normScope.Repo,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("querying secrets for resolution: %w", err)
	}
	defer rows.Close()

	resolved := make(map[string]string)
	for rows.Next() {
		var id, orgID, repo, name string
		var ciphertext, nonce []byte
		var keyVersion int
		if err := rows.Scan(&id, &orgID, &repo, &name, &ciphertext, &nonce, &keyVersion); err != nil {
			return nil, fmt.Errorf("scanning secret row: %w", err)
		}
		if wanted != nil {
			if _, ok := wanted[name]; !ok {
				continue
			}
		}
		pt, err := decryptStoredSecret(cipher, id, SecretScope{OrgID: orgID, Repo: repo}, name, keyVersion, nonce, ciphertext)
		if err != nil {
			return nil, fmt.Errorf("resolving secret %q: %w", strings.TrimSpace(name), err)
		}
		resolved[name] = pt
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return resolved, nil
}
