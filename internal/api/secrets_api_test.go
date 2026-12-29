package api

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/drevci/drev/internal/secrets"
	"github.com/drevci/drev/internal/store"
)

func newTestSecretsCipher(t *testing.T) *secrets.Cipher {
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

func TestSecretsAPI_PutListDeleteAndValidation(t *testing.T) {
	t.Setenv("DREV_API_TOKENS", "test-api-token")
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer s.Close()

	h := New(s, nil, nil, nil, nil, 1, nil, t.TempDir(), false)
	h.SetSecretsCipher(newTestSecretsCipher(t))
	router := h.Routes()

	// Unauthenticated request rejected
	req := httptest.NewRequest(http.MethodGet, "/api/v1/secrets", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rr.Code)
	}

	// Short secret rejected with 400
	req = httptest.NewRequest(http.MethodPut, "/api/v1/secrets/API_KEY", bytes.NewBufferString(`{"value":"abc","repo":"acme/web"}`))
	req.Header.Set("Authorization", "Bearer test-api-token")
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for short secret, got %d: %s", rr.Code, rr.Body.String())
	}

	// Valid PUT returns metadata only (no secret value)
	req = httptest.NewRequest(http.MethodPut, "/api/v1/secrets/API_KEY", bytes.NewBufferString(`{"value":"super_secret_val","repo":"acme/web"}`))
	req.Header.Set("Authorization", "Bearer test-api-token")
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 on PUT, got %d: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "super_secret_val") {
		t.Fatal("PUT response leaked secret value")
	}

	// GET lists metadata only (no secret value)
	req = httptest.NewRequest(http.MethodGet, "/api/v1/secrets?repo=acme/web", nil)
	req.Header.Set("Authorization", "Bearer test-api-token")
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 on GET, got %d: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "super_secret_val") {
		t.Fatal("GET response leaked secret value")
	}
	var listResp struct {
		Secrets []store.SecretMetadata `json:"secrets"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if len(listResp.Secrets) != 1 || listResp.Secrets[0].Name != "API_KEY" {
		t.Fatalf("unexpected list response: %+v", listResp.Secrets)
	}

	// DELETE returns 204
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/secrets/API_KEY?repo=acme/web", nil)
	req.Header.Set("Authorization", "Bearer test-api-token")
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on DELETE, got %d: %s", rr.Code, rr.Body.String())
	}

	// Second DELETE returns 404
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/secrets/API_KEY?repo=acme/web", nil)
	req.Header.Set("Authorization", "Bearer test-api-token")
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on missing DELETE, got %d", rr.Code)
	}
}

func TestSecretsAPI_MissingCipherFailsClosed(t *testing.T) {
	t.Setenv("DREV_API_TOKENS", "test-api-token")
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer s.Close()

	h := New(s, nil, nil, nil, nil, 1, nil, t.TempDir(), false)
	// No cipher set
	router := h.Routes()

	req := httptest.NewRequest(http.MethodPut, "/api/v1/secrets/API_KEY", bytes.NewBufferString(`{"value":"valid_secret"}`))
	req.Header.Set("Authorization", "Bearer test-api-token")
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when key not configured, got %d: %s", rr.Code, rr.Body.String())
	}
}
