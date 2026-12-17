package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestExecuteValidate_DefaultPath_ZeroHTTP(t *testing.T) {
	var httpCalled atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalled.Store(true)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	t.Setenv("DREV_SERVER", srv.URL)
	t.Setenv("DREV_TOKEN", "")

	dir := t.TempDir()
	t.Chdir(dir)

	validYAML := `name: default-pipe
jobs:
  - name: build
    image: alpine:latest
    steps:
      - name: s1
        run: echo ok
  - name: test
    image: alpine:latest
    depends_on: [build]
    steps:
      - name: s2
        run: echo test
`
	if err := os.WriteFile(filepath.Join(dir, ".drev.yml"), []byte(validYAML), 0644); err != nil {
		t.Fatalf("writing .drev.yml: %v", err)
	}

	var out, errOut bytes.Buffer
	code := ExecuteValidate("", &out, &errOut)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, errOut.String())
	}
	if httpCalled.Load() {
		t.Error("expected validate to make zero HTTP requests")
	}
	if !strings.Contains(out.String(), "default-pipe") || !strings.Contains(out.String(), "2 job(s)") {
		t.Errorf("unexpected stdout: %q", out.String())
	}
	if errOut.Len() != 0 {
		t.Errorf("expected empty stderr, got: %q", errOut.String())
	}
}

func TestExecuteValidate_CustomPath(t *testing.T) {
	customPath := filepath.Join(t.TempDir(), "custom.yml")
	yml := `name: custom-pipe
jobs:
  - name: lint
    image: alpine:latest
    steps:
      - name: check
        run: echo lint
`
	if err := os.WriteFile(customPath, []byte(yml), 0644); err != nil {
		t.Fatalf("writing custom.yml: %v", err)
	}

	var out, errOut bytes.Buffer
	code := ExecuteValidate(customPath, &out, &errOut)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, errOut.String())
	}
	if !strings.Contains(out.String(), "custom-pipe") || !strings.Contains(out.String(), "1 job(s)") {
		t.Errorf("unexpected stdout: %q", out.String())
	}
}

func TestExecuteValidate_MissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yml")
	var out, errOut bytes.Buffer
	code := ExecuteValidate(missing, &out, &errOut)
	if code != 1 {
		t.Fatalf("expected exit 1, got %d", code)
	}
	if out.Len() != 0 {
		t.Errorf("expected empty stdout, got: %q", out.String())
	}
	if !strings.Contains(errOut.String(), "Invalid pipeline") {
		t.Errorf("expected helpful error on stderr, got: %q", errOut.String())
	}
}

func TestExecuteValidate_InvalidAndUnknownFields(t *testing.T) {
	cases := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name: "unknown top-level field",
			content: `name: bad
extra_field: 123
jobs:
  - name: j1
    image: alpine
    steps:
      - name: s1
        run: echo hi
`,
			wantErr: "extra_field",
		},
		{
			name:    "invalid YAML syntax",
			content: "name: broken\njobs:\n  - name: [unclosed\n",
			wantErr: "parsing YAML",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "pipe.yml")
			if err := os.WriteFile(p, []byte(tc.content), 0644); err != nil {
				t.Fatalf("writing yaml: %v", err)
			}
			var out, errOut bytes.Buffer
			code := ExecuteValidate(p, &out, &errOut)
			if code != 1 {
				t.Fatalf("expected exit 1, got %d", code)
			}
			if !strings.Contains(errOut.String(), tc.wantErr) {
				t.Errorf("expected %q in stderr, got: %q", tc.wantErr, errOut.String())
			}
		})
	}
}

func TestExecuteCancel_200_PendingOrAlreadyCancelled(t *testing.T) {
	const secretTok = "super-secret-cli-token-200"
	var gotMethod, gotPath, gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "run-123",
			"status": "cancelled",
		})
	}))
	defer srv.Close()

	var out, errOut bytes.Buffer
	code := ExecuteCancel(context.Background(), CancelConfig{
		ServerURL: srv.URL,
		Token:     secretTok,
		RunID:     "run-123",
		Out:       &out,
		ErrOut:    &errOut,
	})
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, errOut.String())
	}
	if gotMethod != http.MethodPost {
		t.Errorf("method = %s, want POST", gotMethod)
	}
	if gotPath != "/api/v1/runs/run-123/cancel" {
		t.Errorf("path = %s, want /api/v1/runs/run-123/cancel", gotPath)
	}
	if gotAuth != "Bearer "+secretTok {
		t.Errorf("Authorization header = %q, want Bearer token", gotAuth)
	}
	if !strings.Contains(out.String(), "run-123") || !strings.Contains(out.String(), "cancelled") {
		t.Errorf("unexpected stdout: %q", out.String())
	}
	if strings.Contains(out.String(), secretTok) || strings.Contains(errOut.String(), secretTok) {
		t.Error("bearer token leaked in output")
	}
}

func TestExecuteCancel_202_RunningRun_ReportsRequestedNotCancelled(t *testing.T) {
	const envTok = "env-fallback-token-202"
	t.Setenv("DREV_TOKEN", envTok)

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(cancelRunningResponse{
			ID:                      "run-running-1",
			Status:                  "running",
			CancellationRequested:   true,
			CancellationRequestedAt: "2026-12-18T00:00:00Z",
			Message:                 "pipeline cancellation requested",
		})
	}))
	defer srv.Close()

	var out, errOut bytes.Buffer
	code := ExecuteCancel(context.Background(), CancelConfig{
		ServerURL: srv.URL,
		RunID:     "run-running-1",
		Out:       &out,
		ErrOut:    &errOut,
	})
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, errOut.String())
	}
	if gotAuth != "Bearer "+envTok {
		t.Errorf("expected DREV_TOKEN fallback header, got %q", gotAuth)
	}
	stdout := out.String()
	if !strings.Contains(stdout, "Cancellation requested") || !strings.Contains(stdout, "status: running") {
		t.Errorf("expected cancellation requested message with running status, got: %q", stdout)
	}
	if strings.Contains(strings.ToLower(stdout), "run run-running-1 cancelled") {
		t.Errorf("must not claim run is already cancelled on 202: %q", stdout)
	}
	if strings.Contains(stdout, envTok) || strings.Contains(errOut.String(), envTok) {
		t.Error("bearer token leaked in output")
	}
}

func TestExecuteCancel_ErrorStatuses(t *testing.T) {
	const secretTok = "secret-tok-err"
	cases := []struct {
		name       string
		statusCode int
		body       string
		wantErr    string
	}{
		{
			name:       "401 unauthorized",
			statusCode: http.StatusUnauthorized,
			body:       `{"error":"invalid token"}`,
			wantErr:    "invalid token",
		},
		{
			name:       "404 not found",
			statusCode: http.StatusNotFound,
			body:       `{"error":"run not found"}`,
			wantErr:    "run not found",
		},
		{
			name:       "409 conflict",
			statusCode: http.StatusConflict,
			body:       `{"error":"cannot cancel run in terminal status: success","status":"success"}`,
			wantErr:    "cannot cancel run in terminal status: success",
		},
		{
			name:       "500 internal error",
			statusCode: http.StatusInternalServerError,
			body:       `{"error":"internal server error"}`,
			wantErr:    "internal server error",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			var out, errOut bytes.Buffer
			code := ExecuteCancel(context.Background(), CancelConfig{
				ServerURL: srv.URL,
				Token:     secretTok,
				RunID:     "run-err",
				Out:       &out,
				ErrOut:    &errOut,
			})
			if code == 0 {
				t.Fatalf("expected nonzero exit for HTTP %d, got 0", tc.statusCode)
			}
			if !strings.Contains(errOut.String(), tc.wantErr) {
				t.Errorf("expected %q in stderr, got: %q", tc.wantErr, errOut.String())
			}
			if strings.Contains(out.String(), secretTok) || strings.Contains(errOut.String(), secretTok) {
				t.Error("bearer token leaked in output")
			}
		})
	}
}

func TestExecuteCancel_MalformedResponsesAndUnreachableServer(t *testing.T) {
	const secretTok = "secret-tok-malformed"

	for _, status := range []int{http.StatusOK, http.StatusAccepted} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{not-valid-json`))
		}))

		var out, errOut bytes.Buffer
		code := ExecuteCancel(context.Background(), CancelConfig{
			ServerURL: srv.URL,
			Token:     secretTok,
			RunID:     "run-bad-json",
			Out:       &out,
			ErrOut:    &errOut,
		})
		srv.Close()

		if code == 0 {
			t.Fatalf("expected nonzero exit for malformed JSON on HTTP %d", status)
		}
		if !strings.Contains(errOut.String(), "Error decoding cancel response") {
			t.Errorf("expected decode error on stderr, got: %q", errOut.String())
		}
	}

	// Unreachable server
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := srv.URL
	srv.Close()

	var out, errOut bytes.Buffer
	code := ExecuteCancel(context.Background(), CancelConfig{
		ServerURL: closedURL,
		Token:     secretTok,
		RunID:     "run-unreachable",
		Timeout:   500 * time.Millisecond,
		Out:       &out,
		ErrOut:    &errOut,
	})
	if code == 0 {
		t.Fatal("expected nonzero exit for unreachable server")
	}
	if !strings.Contains(errOut.String(), "Error requesting cancellation") {
		t.Errorf("expected request error on stderr, got: %q", errOut.String())
	}
	if strings.Contains(errOut.String(), secretTok) {
		t.Error("bearer token leaked in unreachable server error")
	}
}

func TestExecuteCancel_ReservedCharRunIDs_EscapedOnce(t *testing.T) {
	cases := []struct {
		name           string
		baseSuffix     string
		runID          string
		wantRequestURI string
		wantDecoded    string
	}{
		{
			name:           "slash",
			runID:          "run/with/slash",
			wantRequestURI: "/api/v1/runs/run%2Fwith%2Fslash/cancel",
			wantDecoded:    "/api/v1/runs/run/with/slash/cancel",
		},
		{
			name:           "query question mark",
			runID:          "run?foo=bar",
			wantRequestURI: "/api/v1/runs/run%3Ffoo=bar/cancel",
			wantDecoded:    "/api/v1/runs/run?foo=bar/cancel",
		},
		{
			name:           "hash fragment",
			runID:          "run#frag",
			wantRequestURI: "/api/v1/runs/run%23frag/cancel",
			wantDecoded:    "/api/v1/runs/run#frag/cancel",
		},
		{
			name:           "space",
			runID:          "run with space",
			wantRequestURI: "/api/v1/runs/run%20with%20space/cancel",
			wantDecoded:    "/api/v1/runs/run with space/cancel",
		},
		{
			name:           "percent",
			runID:          "run%2Falready",
			wantRequestURI: "/api/v1/runs/run%252Falready/cancel",
			wantDecoded:    "/api/v1/runs/run%2Falready/cancel",
		},
		{
			name:           "base path prefix preserved",
			baseSuffix:     "/drev/",
			runID:          "a/b",
			wantRequestURI: "/drev/api/v1/runs/a%2Fb/cancel",
			wantDecoded:    "/drev/api/v1/runs/a/b/cancel",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotRequestURI, gotPath, gotRawPath, gotRawQuery, gotFragment string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotRequestURI = r.RequestURI
				gotPath = r.URL.Path
				gotRawPath = r.URL.RawPath
				gotRawQuery = r.URL.RawQuery
				gotFragment = r.URL.Fragment
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":     tc.runID,
					"status": "cancelled",
				})
			}))
			defer srv.Close()

			var out, errOut bytes.Buffer
			code := ExecuteCancel(context.Background(), CancelConfig{
				ServerURL: srv.URL + tc.baseSuffix,
				Token:     "tok",
				RunID:     tc.runID,
				Out:       &out,
				ErrOut:    &errOut,
			})
			if code != 0 {
				t.Fatalf("expected exit 0, got %d (stderr: %s)", code, errOut.String())
			}
			if gotRequestURI != tc.wantRequestURI {
				t.Errorf("RequestURI = %q, want %q", gotRequestURI, tc.wantRequestURI)
			}
			if gotPath != tc.wantDecoded {
				t.Errorf("URL.Path = %q, want %q", gotPath, tc.wantDecoded)
			}
			if gotRawPath != "" && gotRawPath != tc.wantRequestURI {
				t.Errorf("URL.RawPath = %q, want %q", gotRawPath, tc.wantRequestURI)
			}
			if gotRawQuery != "" {
				t.Errorf("expected empty RawQuery, got %q", gotRawQuery)
			}
			if gotFragment != "" {
				t.Errorf("expected empty Fragment, got %q", gotFragment)
			}
		})
	}
}

func TestExecuteCancel_MissingToken_OmitsAuthHeader(t *testing.T) {
	t.Setenv("DREV_TOKEN", "")
	var authHeaderPresent bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, authHeaderPresent = r.Header["Authorization"]
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"missing token"}`))
	}))
	defer srv.Close()

	var out, errOut bytes.Buffer
	code := ExecuteCancel(context.Background(), CancelConfig{
		ServerURL: srv.URL,
		Token:     "",
		RunID:     "run-no-token",
		Out:       &out,
		ErrOut:    &errOut,
	})
	if code == 0 {
		t.Fatal("expected nonzero exit when server returns 401")
	}
	if authHeaderPresent {
		t.Error("expected Authorization header to be omitted when token is empty")
	}
	if !strings.Contains(errOut.String(), "missing token") {
		t.Errorf("expected 'missing token' on stderr, got: %q", errOut.String())
	}
}

func TestExecuteCancel_ContextCancellation_And_HTTPTimeout(t *testing.T) {
	t.Run("context cancellation", func(t *testing.T) {
		reqStarted := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(reqStarted)
			<-r.Context().Done()
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-reqStarted
			cancel()
		}()

		var out, errOut bytes.Buffer
		code := ExecuteCancel(ctx, CancelConfig{
			ServerURL: srv.URL,
			Token:     "tok",
			RunID:     "run-ctx-cancel",
			Timeout:   5 * time.Second,
			Out:       &out,
			ErrOut:    &errOut,
		})
		if code == 0 {
			t.Fatal("expected nonzero exit on context cancellation")
		}
		if !strings.Contains(errOut.String(), "Error requesting cancellation") {
			t.Errorf("expected cancellation error on stderr, got: %q", errOut.String())
		}
	})

	t.Run("http timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer srv.Close()

		var out, errOut bytes.Buffer
		code := ExecuteCancel(context.Background(), CancelConfig{
			ServerURL: srv.URL,
			Token:     "tok",
			RunID:     "run-timeout",
			Timeout:   25 * time.Millisecond,
			Out:       &out,
			ErrOut:    &errOut,
		})
		if code == 0 {
			t.Fatal("expected nonzero exit on HTTP timeout")
		}
		if !strings.Contains(errOut.String(), "Error requesting cancellation") {
			t.Errorf("expected timeout error on stderr, got: %q", errOut.String())
		}
	})
}

func TestExecuteCancel_Unexpected200Payloads(t *testing.T) {
	t.Run("empty body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		var out, errOut bytes.Buffer
		code := ExecuteCancel(context.Background(), CancelConfig{
			ServerURL: srv.URL,
			Token:     "tok",
			RunID:     "run-empty-200",
			Out:       &out,
			ErrOut:    &errOut,
		})
		if code == 0 {
			t.Fatal("expected nonzero exit for empty 200 body")
		}
		if !strings.Contains(errOut.String(), "Error decoding cancel response (HTTP 200)") {
			t.Errorf("expected decode error on stderr, got: %q", errOut.String())
		}
	})

	t.Run("missing status field", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"run-missing-status"}`))
		}))
		defer srv.Close()

		var out, errOut bytes.Buffer
		code := ExecuteCancel(context.Background(), CancelConfig{
			ServerURL: srv.URL,
			Token:     "tok",
			RunID:     "run-missing-status",
			Out:       &out,
			ErrOut:    &errOut,
		})
		if code == 0 {
			t.Fatal("expected nonzero exit for 200 body missing status")
		}
		if !strings.Contains(errOut.String(), "Error decoding cancel response (HTTP 200)") {
			t.Errorf("expected decode error on stderr, got: %q", errOut.String())
		}
	})

	t.Run("non-cancelled status reported accurately", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"run-other","status":"pending"}`))
		}))
		defer srv.Close()

		var out, errOut bytes.Buffer
		code := ExecuteCancel(context.Background(), CancelConfig{
			ServerURL: srv.URL,
			Token:     "tok",
			RunID:     "run-other",
			Out:       &out,
			ErrOut:    &errOut,
		})
		if code != 0 {
			t.Fatalf("expected exit 0, got %d (stderr: %s)", code, errOut.String())
		}
		if strings.Contains(out.String(), "cancelled") {
			t.Errorf("must not claim run is cancelled when status is pending: %q", out.String())
		}
		if !strings.Contains(out.String(), "status: pending") {
			t.Errorf("expected 'status: pending' in stdout, got: %q", out.String())
		}
	})
}
