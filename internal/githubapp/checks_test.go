package githubapp

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newTestChecksServerAndClient(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *ChecksClient) {
	t.Helper()
	var tokenCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/access_tokens") {
			n := tokenCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"token":      "ghs_test_secret_token_" + string(rune('0'+n)),
				"expires_at": time.Now().Add(1 * time.Hour).UTC().Format(time.RFC3339),
			})
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	keyPEM := generateChecksTestRSAKeyPEM(t)
	cfg := Config{
		Enabled:       true,
		AppID:         12345,
		PrivateKeyPEM: keyPEM,
		APIBaseURL:    srv.URL,
	}
	tp, err := NewTokenProvider(cfg)
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}
	cc, err := NewChecksClient(tp)
	if err != nil {
		t.Fatalf("NewChecksClient: %v", err)
	}
	return srv, cc
}

func TestChecksClient_CreateAndUpdateCheckRun(t *testing.T) {
	var gotCreateMethod, gotCreatePath, gotCreateAuth, gotCreateAccept, gotCreateAPIVer string
	var gotCreateBody CreateCheckRunRequest
	var gotUpdateMethod, gotUpdatePath string
	var gotUpdateBody UpdateCheckRunRequest

	_, cc := newTestChecksServerAndClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/acme/web/check-runs":
			gotCreateMethod = r.Method
			gotCreatePath = r.URL.Path
			gotCreateAuth = r.Header.Get("Authorization")
			gotCreateAccept = r.Header.Get("Accept")
			gotCreateAPIVer = r.Header.Get("X-GitHub-Api-Version")
			_ = json.NewDecoder(r.Body).Decode(&gotCreateBody)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(CheckRunResponse{
				ID:     55501,
				Name:   gotCreateBody.Name,
				Status: gotCreateBody.Status,
			})
		case "/repos/acme/web/check-runs/55501":
			gotUpdateMethod = r.Method
			gotUpdatePath = r.URL.Path
			_ = json.NewDecoder(r.Body).Decode(&gotUpdateBody)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(CheckRunResponse{
				ID:         55501,
				Name:       "Drev CI",
				Status:     gotUpdateBody.Status,
				Conclusion: gotUpdateBody.Conclusion,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	created, err := cc.CreateCheckRun(context.Background(), 42, "acme", "web", CreateCheckRunRequest{
		Name:       "Drev CI",
		HeadSHA:    "1111111111111111111111111111111111111111",
		Status:     "queued",
		ExternalID: "run-123",
		DetailsURL: "https://ci.example.com/runs/run-123",
		Output: &CheckRunOutput{
			Title:   "Pipeline queued",
			Summary: "Waiting for worker",
		},
	})
	if err != nil {
		t.Fatalf("CreateCheckRun: %v", err)
	}
	if created.ID != 55501 {
		t.Errorf("created.ID = %d, want 55501", created.ID)
	}
	if gotCreateMethod != http.MethodPost || gotCreatePath != "/repos/acme/web/check-runs" {
		t.Errorf("create request = %s %s", gotCreateMethod, gotCreatePath)
	}
	if !strings.HasPrefix(gotCreateAuth, "Bearer ghs_test_secret_token_") {
		t.Errorf("unexpected Authorization header: %q", gotCreateAuth)
	}
	if gotCreateAccept != "application/vnd.github+json" || gotCreateAPIVer != gitHubAPIVersion {
		t.Errorf("headers Accept=%q Version=%q", gotCreateAccept, gotCreateAPIVer)
	}
	if gotCreateBody.Output == nil || gotCreateBody.Output.Title != "Pipeline queued" {
		t.Errorf("unexpected create output: %+v", gotCreateBody.Output)
	}

	updated, err := cc.UpdateCheckRun(context.Background(), 42, "acme", "web", 55501, UpdateCheckRunRequest{
		Status:     "completed",
		Conclusion: "success",
		Output: &CheckRunOutput{
			Title:   "Pipeline succeeded",
			Summary: "All 3 jobs passed",
		},
	})
	if err != nil {
		t.Fatalf("UpdateCheckRun: %v", err)
	}
	if updated.Conclusion != "success" {
		t.Errorf("updated.Conclusion = %q, want success", updated.Conclusion)
	}
	if gotUpdateMethod != http.MethodPatch || gotUpdatePath != "/repos/acme/web/check-runs/55501" {
		t.Errorf("update request = %s %s", gotUpdateMethod, gotUpdatePath)
	}
}

func TestChecksClient_401InvalidatesAndRetriesOnce(t *testing.T) {
	var checkCalls atomic.Int32
	_, cc := newTestChecksServerAndClient(t, func(w http.ResponseWriter, r *http.Request) {
		n := checkCalls.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"Bad credentials"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(CheckRunResponse{ID: 777, Name: "Drev CI", Status: "queued"})
	})

	resp, err := cc.CreateCheckRun(context.Background(), 42, "acme", "web", CreateCheckRunRequest{
		Name:    "Drev CI",
		HeadSHA: "2222222222222222222222222222222222222222",
	})
	if err != nil {
		t.Fatalf("CreateCheckRun after 401 retry: %v", err)
	}
	if resp.ID != 777 || checkCalls.Load() != 2 {
		t.Errorf("resp.ID=%d calls=%d, want 777 and 2", resp.ID, checkCalls.Load())
	}
}

func TestChecksClient_PathPrefixAndRedirectRejectionAndRedaction(t *testing.T) {
	var tokenCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v3/app/installations/42/access_tokens" {
			tokenCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"token":      "ghs_super_secret_do_not_leak",
				"expires_at": time.Now().Add(1 * time.Hour).UTC().Format(time.RFC3339),
			})
			return
		}
		if r.URL.Path == "/api/v3/repos/acme/redirect/check-runs" {
			http.Redirect(w, r, "/evil", http.StatusFound)
			return
		}
		if r.URL.Path == "/api/v3/repos/acme/err/check-runs" {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"secret":"should_not_appear_in_error"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		Enabled:       true,
		AppID:         12345,
		PrivateKeyPEM: generateChecksTestRSAKeyPEM(t),
		APIBaseURL:    srv.URL + "/api/v3",
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}
	cc, err := NewChecksClient(tp)
	if err != nil {
		t.Fatalf("NewChecksClient: %v", err)
	}

	_, err = cc.CreateCheckRun(context.Background(), 42, "acme", "redirect", CreateCheckRunRequest{
		Name:    "Drev CI",
		HeadSHA: "3333333333333333333333333333333333333333",
	})
	if err == nil || !strings.Contains(err.Error(), "302") {
		t.Errorf("expected 302 redirect error, got %v", err)
	}
	if strings.Contains(err.Error(), "ghs_super_secret_do_not_leak") {
		t.Errorf("token leaked in error: %v", err)
	}

	_, err = cc.CreateCheckRun(context.Background(), 42, "acme", "err", CreateCheckRunRequest{
		Name:    "Drev CI",
		HeadSHA: "3333333333333333333333333333333333333333",
	})
	if err == nil || !strings.Contains(err.Error(), "422") {
		t.Errorf("expected 422 error, got %v", err)
	}
	if strings.Contains(err.Error(), "should_not_appear_in_error") || strings.Contains(err.Error(), "ghs_super_secret_do_not_leak") {
		t.Errorf("sensitive body/token leaked in error: %v", err)
	}
}

func TestChecksClient_ContextCancellation(t *testing.T) {
	_, cc := newTestChecksServerAndClient(t, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := cc.CreateCheckRun(ctx, 42, "acme", "web", CreateCheckRunRequest{
		Name:    "Drev CI",
		HeadSHA: "4444444444444444444444444444444444444444",
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

func generateChecksTestRSAKeyPEM(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	der := x509.MarshalPKCS1PrivateKey(key)
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: der,
	}))
}
