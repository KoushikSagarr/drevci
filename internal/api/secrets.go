package api

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"

	"github.com/drevci/drev/internal/auth"
	"github.com/drevci/drev/internal/secrets"
	"github.com/drevci/drev/internal/store"
	"github.com/go-chi/chi/v5"
)

// SetSecretsCipher sets the AES-256-GCM cipher used by secret management endpoints.
// Must be called during startup before serving requests.
func (h *Handler) SetSecretsCipher(c *secrets.Cipher) {
	h.secretsCipher = c
}

type putSecretRequest struct {
	Value string `json:"value"`
	Repo  string `json:"repo,omitempty"`
}

func (h *Handler) resolveSecretOrgID(w http.ResponseWriter, r *http.Request) (string, bool) {
	org := auth.GetOrgContext(r)
	if org == nil {
		// Single-tenant static-token mode uses empty OrgID.
		return "", true
	}
	orgID := strings.TrimSpace(org.OrgID)
	if orgID == "" {
		log.Printf("[api] reject secret request: authenticated SaaS context has empty OrgID")
		writeJSONError(w, http.StatusInternalServerError, "invalid authenticated organization context")
		return "", false
	}
	return orgID, true
}

func (h *Handler) putSecret(w http.ResponseWriter, r *http.Request) {
	orgID, ok := h.resolveSecretOrgID(w, r)
	if !ok {
		return
	}
	name := chi.URLParam(r, "name")

	var req putSecretRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if len(req.Value) < secrets.MinSecretLength {
		writeJSONError(w, http.StatusBadRequest, "secret value must be at least 4 bytes")
		return
	}

	meta, err := h.store.SetSecret(r.Context(), h.secretsCipher, store.SecretScope{
		OrgID: orgID,
		Repo:  req.Repo,
	}, name, req.Value)
	if err != nil {
		switch {
		case errors.Is(err, secrets.ErrKeyNotConfigured):
			writeJSONError(w, http.StatusServiceUnavailable, "secrets encryption key is not configured")
		case errors.Is(err, store.ErrInvalidSecretName):
			writeJSONError(w, http.StatusBadRequest, "invalid secret name")
		case errors.Is(err, store.ErrInvalidSecretScope):
			writeJSONError(w, http.StatusBadRequest, "invalid repository scope")
		default:
			log.Printf("[api] failed to store secret %q: %v", name, err)
			writeJSONError(w, http.StatusInternalServerError, "failed to store secret")
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(meta)
}

func (h *Handler) listSecrets(w http.ResponseWriter, r *http.Request) {
	orgID, ok := h.resolveSecretOrgID(w, r)
	if !ok {
		return
	}
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))

	items, err := h.store.ListSecretNames(r.Context(), store.SecretScope{
		OrgID: orgID,
		Repo:  repo,
	})
	if err != nil {
		if errors.Is(err, store.ErrInvalidSecretScope) {
			writeJSONError(w, http.StatusBadRequest, "invalid repository scope")
			return
		}
		log.Printf("[api] failed to list secrets: %v", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list secrets")
		return
	}
	if items == nil {
		items = []store.SecretMetadata{}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"secrets": items,
	})
}

func (h *Handler) deleteSecret(w http.ResponseWriter, r *http.Request) {
	orgID, ok := h.resolveSecretOrgID(w, r)
	if !ok {
		return
	}
	name := chi.URLParam(r, "name")
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))

	err := h.store.DeleteSecret(r.Context(), store.SecretScope{
		OrgID: orgID,
		Repo:  repo,
	}, name)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrSecretNotFound):
			writeJSONError(w, http.StatusNotFound, "secret not found")
		case errors.Is(err, store.ErrInvalidSecretName):
			writeJSONError(w, http.StatusBadRequest, "invalid secret name")
		case errors.Is(err, store.ErrInvalidSecretScope):
			writeJSONError(w, http.StatusBadRequest, "invalid repository scope")
		default:
			log.Printf("[api] failed to delete secret %q: %v", name, err)
			writeJSONError(w, http.StatusInternalServerError, "failed to delete secret")
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": msg,
	})
}
