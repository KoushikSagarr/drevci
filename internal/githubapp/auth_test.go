package githubapp

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func generateTestRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generating RSA key: %v", err)
	}
	return key
}

func encodePKCS1PEM(key *rsa.PrivateKey) string {
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))
}

func encodePKCS8PEM(t *testing.T, key any) string {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshaling PKCS#8 key: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: der,
	}))
}

func verifyRS256JWT(t *testing.T, token string, pub *rsa.PublicKey) (jwtHeader, jwtClaims) {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWT parts, got %d", len(parts))
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decoding JWT header: %v", err)
	}
	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decoding JWT claims: %v", err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("decoding JWT signature: %v", err)
	}

	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sigBytes); err != nil {
		t.Fatalf("JWT signature verification failed: %v", err)
	}

	var h jwtHeader
	var c jwtClaims
	if err := json.Unmarshal(headerBytes, &h); err != nil {
		t.Fatalf("unmarshaling JWT header: %v", err)
	}
	if err := json.Unmarshal(claimsBytes, &c); err != nil {
		t.Fatalf("unmarshaling JWT claims: %v", err)
	}
	return h, c
}

func TestConfig_DisabledWhenUnset(t *testing.T) {
	t.Setenv(EnvAppID, "")
	t.Setenv(EnvPrivateKey, "")
	t.Setenv(EnvPrivateKeyFile, "")
	t.Setenv(EnvAPIURL, "")

	cfg, err := LoadConfigFromEnv()
	if err != nil {
		t.Fatalf("expected no error when disabled, got: %v", err)
	}
	if cfg.Enabled {
		t.Error("expected Enabled=false when no GitHub App credentials set")
	}

	tp, err := NewTokenProvider(cfg)
	if err != nil {
		t.Fatalf("expected no error creating disabled provider, got: %v", err)
	}
	if tp != nil {
		t.Error("expected nil TokenProvider when disabled")
	}
}

func TestConfig_PKCS1_And_PKCS8_And_EscapedNewlines_And_File(t *testing.T) {
	key := generateTestRSAKey(t)
	pkcs1 := encodePKCS1PEM(key)
	pkcs8 := encodePKCS8PEM(t, key)

	t.Run("PKCS#1 inline with literal backslash-n", func(t *testing.T) {
		escaped := strings.ReplaceAll(pkcs1, "\n", `\n`)
		tp, err := NewTokenProvider(Config{AppID: 12345, PrivateKeyPEM: escaped})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if tp == nil {
			t.Fatal("expected non-nil TokenProvider")
		}
	})

	t.Run("PKCS#8 inline", func(t *testing.T) {
		tp, err := NewTokenProvider(Config{AppID: 12345, PrivateKeyPEM: pkcs8})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if tp == nil {
			t.Fatal("expected non-nil TokenProvider")
		}
	})

	t.Run("PKCS#1 from file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "app.pem")
		if err := os.WriteFile(path, []byte(pkcs1), 0600); err != nil {
			t.Fatalf("writing key file: %v", err)
		}
		tp, err := NewTokenProvider(Config{AppID: 12345, PrivateKeyPath: path})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if tp == nil {
			t.Fatal("expected non-nil TokenProvider")
		}
	})
}

func TestConfig_ValidationErrors_And_NoKeyLeak(t *testing.T) {
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating EC key: %v", err)
	}
	nonRSAPEM := encodePKCS8PEM(t, ecKey)
	rsaKey := generateTestRSAKey(t)
	validPEM := encodePKCS1PEM(rsaKey)
	sentinelPEM := "SECRET-PEM-SENTINEL-DO-NOT-LEAK"

	keyFile := filepath.Join(t.TempDir(), "key.pem")
	if err := os.WriteFile(keyFile, []byte(validPEM), 0600); err != nil {
		t.Fatalf("writing key file: %v", err)
	}

	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "missing app ID", cfg: Config{PrivateKeyPEM: validPEM}},
		{name: "negative app ID", cfg: Config{AppID: -5, PrivateKeyPEM: validPEM}},
		{name: "missing private key", cfg: Config{AppID: 42}},
		{name: "both inline and file", cfg: Config{AppID: 42, PrivateKeyPEM: validPEM, PrivateKeyPath: keyFile}},
		{name: "invalid PEM", cfg: Config{AppID: 42, PrivateKeyPEM: sentinelPEM}},
		{name: "non-RSA key", cfg: Config{AppID: 42, PrivateKeyPEM: nonRSAPEM}},
		{name: "invalid API URL scheme", cfg: Config{AppID: 42, PrivateKeyPEM: validPEM, APIBaseURL: "ftp://api.github.com"}},
		{name: "API URL with query", cfg: Config{AppID: 42, PrivateKeyPEM: validPEM, APIBaseURL: "https://api.github.com?foo=bar"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewTokenProvider(tc.cfg)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if strings.Contains(err.Error(), sentinelPEM) || strings.Contains(err.Error(), "BEGIN") {
				t.Errorf("error leaked private key material: %v", err)
			}
		})
	}
}

func TestGenerateAppJWT_HeaderClaimsAndSignature(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	tp, err := NewTokenProvider(Config{
		AppID:         987654,
		PrivateKeyPEM: encodePKCS1PEM(key),
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}

	tok, err := tp.GenerateAppJWT()
	if err != nil {
		t.Fatalf("GenerateAppJWT: %v", err)
	}

	h, c := verifyRS256JWT(t, tok, &key.PublicKey)
	if h.Alg != "RS256" || h.Typ != "JWT" {
		t.Errorf("unexpected header: %+v", h)
	}
	if c.Iss != "987654" {
		t.Errorf("iss = %q, want %q", c.Iss, "987654")
	}
	if c.Iat != fixedNow.Add(-60*time.Second).Unix() {
		t.Errorf("iat = %d, want %d", c.Iat, fixedNow.Add(-60*time.Second).Unix())
	}
	if c.Exp != fixedNow.Add(9*time.Minute).Unix() {
		t.Errorf("exp = %d, want %d", c.Exp, fixedNow.Add(9*time.Minute).Unix())
	}
}

func TestTokenProvider_Exchange_Cache_Refresh_Invalidate(t *testing.T) {
	key := generateTestRSAKey(t)
	var mu sync.Mutex
	currentTime := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return currentTime
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		if r.URL.Path != "/app/installations/777/access_tokens" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Accept") != "application/vnd.github+json" {
			t.Errorf("unexpected Accept header: %q", r.Header.Get("Accept"))
		}
		if r.Header.Get("X-GitHub-Api-Version") != gitHubAPIVersion {
			t.Errorf("unexpected API version header: %q", r.Header.Get("X-GitHub-Api-Version"))
		}
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") {
			t.Errorf("missing Bearer JWT header: %q", auth)
		}
		verifyRS256JWT(t, strings.TrimPrefix(auth, "Bearer "), &key.PublicKey)

		exp := nowFn().Add(1 * time.Hour).Format(time.RFC3339)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      fmt.Sprintf("ghs_token_%d", n),
			"expires_at": exp,
		})
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		AppID:         111,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}

	// 1. Initial exchange
	tok1, err := tp.GetToken(context.Background(), 777)
	if err != nil || tok1 != "ghs_token_1" {
		t.Fatalf("got (%q, %v), want (ghs_token_1, nil)", tok1, err)
	}

	// 2. Cache hit (30m remaining > 5m margin)
	mu.Lock()
	currentTime = currentTime.Add(30 * time.Minute)
	mu.Unlock()

	tok2, err := tp.GetToken(context.Background(), 777)
	if err != nil || tok2 != "ghs_token_1" || calls.Load() != 1 {
		t.Fatalf("expected cache hit ghs_token_1 (calls=1), got (%q, %v, calls=%d)", tok2, err, calls.Load())
	}

	// 3. Refresh when <= 5m remaining
	mu.Lock()
	currentTime = currentTime.Add(26 * time.Minute) // 4m remaining
	mu.Unlock()

	tok3, err := tp.GetToken(context.Background(), 777)
	if err != nil || tok3 != "ghs_token_2" || calls.Load() != 2 {
		t.Fatalf("expected refresh ghs_token_2 (calls=2), got (%q, %v, calls=%d)", tok3, err, calls.Load())
	}

	// 4. Explicit Invalidate forces fresh exchange
	tp.Invalidate(777)
	tok4, err := tp.GetToken(context.Background(), 777)
	if err != nil || tok4 != "ghs_token_3" || calls.Load() != 3 {
		t.Fatalf("expected post-invalidate refresh ghs_token_3 (calls=3), got (%q, %v, calls=%d)", tok4, err, calls.Load())
	}
}

func TestTokenProvider_ConcurrentDeduplication_And_InstallationIsolation(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	var calls101, calls202 atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var tok string
		switch r.URL.Path {
		case "/app/installations/101/access_tokens":
			calls101.Add(1)
			tok = "ghs_inst_101"
		case "/app/installations/202/access_tokens":
			calls202.Add(1)
			tok = "ghs_inst_202"
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      tok,
			"expires_at": fixedNow.Add(1 * time.Hour).Format(time.RFC3339),
		})
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		AppID:         222,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL,
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		instID := int64(101)
		wantTok := "ghs_inst_101"
		if i%2 == 1 {
			instID = 202
			wantTok = "ghs_inst_202"
		}
		go func(id int64, want string) {
			defer wg.Done()
			got, err := tp.GetToken(context.Background(), id)
			if err != nil {
				errs <- err
				return
			}
			if got != want {
				errs <- fmt.Errorf("installation %d got %q, want %q", id, got, want)
			}
		}(instID, wantTok)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}
	if calls101.Load() != 1 || calls202.Load() != 1 {
		t.Errorf("expected exactly 1 call per installation, got 101=%d 202=%d", calls101.Load(), calls202.Load())
	}
}

func TestTokenProvider_Errors_MalformedResponses_Timeout_And_Redaction(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	t.Run("invalid installation ID", func(t *testing.T) {
		tp, _ := NewTokenProvider(Config{AppID: 1, PrivateKeyPEM: encodePKCS1PEM(key)})
		if _, err := tp.GetToken(context.Background(), 0); !errors.Is(err, ErrInvalidInstallationID) {
			t.Errorf("expected ErrInvalidInstallationID, got: %v", err)
		}
	})

	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(fmt.Sprintf("HTTP_%d_no_body_leak", status), func(t *testing.T) {
			const secretBody = "SENSITIVE_UPSTREAM_BODY_123"
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(secretBody))
			}))
			defer srv.Close()

			tp, _ := NewTokenProvider(Config{
				AppID:         1,
				PrivateKeyPEM: encodePKCS1PEM(key),
				APIBaseURL:    srv.URL,
				Now:           func() time.Time { return fixedNow },
			})
			_, err := tp.GetToken(context.Background(), 55)
			if err == nil {
				t.Fatalf("expected error for HTTP %d, got nil", status)
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("status %d", status)) {
				t.Errorf("expected status code in error, got: %v", err)
			}
			if strings.Contains(err.Error(), secretBody) {
				t.Errorf("error leaked raw response body: %v", err)
			}
		})
	}

	malformedCases := []struct {
		name string
		body string
	}{
		{name: "malformed JSON", body: `{bad`},
		{name: "empty token", body: fmt.Sprintf(`{"token":"","expires_at":"%s"}`, fixedNow.Add(time.Hour).Format(time.RFC3339))},
		{name: "invalid expiry", body: `{"token":"ghs_ok","expires_at":"not-a-time"}`},
		{name: "already expired", body: fmt.Sprintf(`{"token":"ghs_old","expires_at":"%s"}`, fixedNow.Add(-time.Minute).Format(time.RFC3339))},
	}

	for _, tc := range malformedCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			tp, _ := NewTokenProvider(Config{
				AppID:         1,
				PrivateKeyPEM: encodePKCS1PEM(key),
				APIBaseURL:    srv.URL,
				Now:           func() time.Time { return fixedNow },
			})
			if _, err := tp.GetToken(context.Background(), 55); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	t.Run("timeout and context cancellation", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer srv.Close()

		tp, _ := NewTokenProvider(Config{
			AppID:         1,
			PrivateKeyPEM: encodePKCS1PEM(key),
			APIBaseURL:    srv.URL,
			HTTPClient:    &http.Client{Timeout: 30 * time.Millisecond},
			Now:           func() time.Time { return fixedNow },
		})
		if _, err := tp.GetToken(context.Background(), 55); err == nil {
			t.Fatal("expected timeout error, got nil")
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := tp.GetToken(ctx, 55); err == nil {
			t.Fatal("expected cancellation error, got nil")
		}
	})
}

func TestTokenProvider_M01_CallerCancellationDoesNotAbortSharedRefresh(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	exchangeStarted := make(chan struct{})
	releaseExchange := make(chan struct{})
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		close(exchangeStarted)
		<-releaseExchange
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      "ghs_shared_ok",
			"expires_at": fixedNow.Add(1 * time.Hour).Format(time.RFC3339),
		})
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		AppID:         100,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL,
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}

	ctxA, cancelA := context.WithCancel(context.Background())
	errChA := make(chan error, 1)
	go func() {
		_, err := tp.GetToken(ctxA, 303)
		errChA <- err
	}()

	<-exchangeStarted

	tokChB := make(chan string, 1)
	errChB := make(chan error, 1)
	go func() {
		tok, err := tp.GetToken(context.Background(), 303)
		tokChB <- tok
		errChB <- err
	}()

	// Cancel Caller A while exchange is running; Caller B must still succeed.
	cancelA()
	if errA := <-errChA; !errors.Is(errA, context.Canceled) {
		t.Fatalf("expected Caller A to receive context.Canceled, got: %v", errA)
	}

	close(releaseExchange)

	if errB := <-errChB; errB != nil {
		t.Fatalf("expected Caller B to succeed despite Caller A cancelling, got: %v", errB)
	}
	if gotB := <-tokChB; gotB != "ghs_shared_ok" {
		t.Errorf("Caller B got %q, want %q", gotB, "ghs_shared_ok")
	}
	if calls.Load() != 1 {
		t.Errorf("expected exactly 1 exchange, got %d", calls.Load())
	}
}

func TestTokenProvider_M02_RejectsRedirects(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		t.Run(fmt.Sprintf("HTTP_%d", status), func(t *testing.T) {
			var redirected atomic.Bool
			targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected.Store(true)
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"token":      "ghs_should_not_follow",
					"expires_at": fixedNow.Add(time.Hour).Format(time.RFC3339),
				})
			}))
			defer targetSrv.Close()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, targetSrv.URL+"/leak", status)
			}))
			defer srv.Close()

			tp, err := NewTokenProvider(Config{
				AppID:         1,
				PrivateKeyPEM: encodePKCS1PEM(key),
				APIBaseURL:    srv.URL,
				Now:           func() time.Time { return fixedNow },
			})
			if err != nil {
				t.Fatalf("NewTokenProvider: %v", err)
			}

			_, err = tp.GetToken(context.Background(), 404)
			if err == nil {
				t.Fatalf("expected error on redirect HTTP %d, got nil", status)
			}
			if redirected.Load() {
				t.Errorf("token provider followed HTTP %d redirect", status)
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("status %d", status)) {
				t.Errorf("expected status %d in error, got: %v", status, err)
			}
			if strings.Contains(err.Error(), "ghs_should_not_follow") {
				t.Errorf("error leaked token: %v", err)
			}
		})
	}
}

func TestTokenProvider_L01_InvalidateDuringInFlight_GenerationIsolation(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls101 atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/app/installations/101/access_tokens":
			n := calls101.Add(1)
			tok := fmt.Sprintf("ghs_101_%d", n)
			if n == 1 {
				close(firstStarted)
				<-releaseFirst
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"token":      tok,
				"expires_at": fixedNow.Add(1 * time.Hour).Format(time.RFC3339),
			})
		case "/app/installations/202/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"token":      "ghs_202_stable",
				"expires_at": fixedNow.Add(1 * time.Hour).Format(time.RFC3339),
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		AppID:         1,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL,
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}

	// Pre-populate installation 202 so we can verify invalidating 101 doesn't affect it.
	tok202, err := tp.GetToken(context.Background(), 202)
	if err != nil || tok202 != "ghs_202_stable" {
		t.Fatalf("expected ghs_202_stable, got (%q, %v)", tok202, err)
	}

	// Start exchange 1 for installation 101.
	tok1Ch := make(chan string, 1)
	err1Ch := make(chan error, 1)
	go func() {
		tok, err := tp.GetToken(context.Background(), 101)
		tok1Ch <- tok
		err1Ch <- err
	}()

	<-firstStarted

	// Invalidate 101 while exchange 1 is in flight.
	tp.Invalidate(101)

	// New caller arriving after Invalidate must trigger exchange 2 rather than joining exchange 1.
	tok2, err := tp.GetToken(context.Background(), 101)
	if err != nil {
		t.Fatalf("post-invalidate caller failed: %v", err)
	}
	if tok2 != "ghs_101_2" {
		t.Errorf("post-invalidate caller got %q, want %q", tok2, "ghs_101_2")
	}

	// Now let exchange 1 complete; it must NOT overwrite the cached ghs_101_2 token.
	close(releaseFirst)
	if err1 := <-err1Ch; err1 != nil {
		t.Fatalf("first caller failed: %v", err1)
	}
	if tok1 := <-tok1Ch; tok1 != "ghs_101_1" {
		t.Errorf("first caller got %q, want %q", tok1, "ghs_101_1")
	}

	// Subsequent call must still see ghs_101_2 from cache (no third exchange).
	tok3, err := tp.GetToken(context.Background(), 101)
	if err != nil || tok3 != "ghs_101_2" {
		t.Errorf("expected cached ghs_101_2, got (%q, %v)", tok3, err)
	}
	if calls101.Load() != 2 {
		t.Errorf("expected exactly 2 calls for 101, got %d", calls101.Load())
	}

	// Installation 202 remains completely unaffected.
	tp.mu.Lock()
	cached202, ok := tp.cache[202]
	tp.mu.Unlock()
	if !ok || cached202.token != "ghs_202_stable" {
		t.Errorf("installation 202 cache was disturbed: ok=%v token=%q", ok, cached202.token)
	}
}

func TestTokenProvider_L02_ExpiresAt_SecondAndFractionalRFC3339(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name      string
		expiresAt string
	}{
		{name: "second precision", expiresAt: fixedNow.Add(time.Hour).Format(time.RFC3339)},
		{name: "fractional seconds", expiresAt: fixedNow.Add(time.Hour + 123*time.Millisecond).Format(time.RFC3339Nano)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"token":      "ghs_ts_ok",
					"expires_at": tc.expiresAt,
				})
			}))
			defer srv.Close()

			tp, _ := NewTokenProvider(Config{
				AppID:         1,
				PrivateKeyPEM: encodePKCS1PEM(key),
				APIBaseURL:    srv.URL,
				Now:           func() time.Time { return fixedNow },
			})
			tok, err := tp.GetToken(context.Background(), 12)
			if err != nil || tok != "ghs_ts_ok" {
				t.Fatalf("expected (ghs_ts_ok, nil), got (%q, %v)", tok, err)
			}
		})
	}
}

func TestTokenProvider_RefreshBoundary_ExactlyFiveMinutes(t *testing.T) {
	key := generateTestRSAKey(t)
	var mu sync.Mutex
	curNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	expires := curNow.Add(1 * time.Hour)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curNow
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      fmt.Sprintf("ghs_bnd_%d", n),
			"expires_at": expires.Format(time.RFC3339),
		})
	}))
	defer srv.Close()

	tp, _ := NewTokenProvider(Config{
		AppID:         1,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL,
		Now:           nowFn,
	})

	if _, err := tp.GetToken(context.Background(), 88); err != nil {
		t.Fatalf("initial fetch: %v", err)
	}

	// 5m + 1s remaining -> cache hit
	mu.Lock()
	curNow = expires.Add(-(5*time.Minute + time.Second))
	mu.Unlock()
	tok, err := tp.GetToken(context.Background(), 88)
	if err != nil || tok != "ghs_bnd_1" || calls.Load() != 1 {
		t.Fatalf("expected cache hit at 5m+1s, got (%q, %v, calls=%d)", tok, err, calls.Load())
	}

	// Exactly 5m remaining -> refresh
	mu.Lock()
	curNow = expires.Add(-5 * time.Minute)
	mu.Unlock()
	tok, err = tp.GetToken(context.Background(), 88)
	if err != nil || tok != "ghs_bnd_2" || calls.Load() != 2 {
		t.Fatalf("expected refresh at exactly 5m, got (%q, %v, calls=%d)", tok, err, calls.Load())
	}
}

func TestTokenProvider_APIURLPrefixAndTrailingSlashes(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      "ghs_ghe_ok",
			"expires_at": fixedNow.Add(time.Hour).Format(time.RFC3339),
		})
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		AppID:         1,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL + "/api/v3///",
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}
	if _, err := tp.GetToken(context.Background(), 99); err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if gotPath != "/api/v3/app/installations/99/access_tokens" {
		t.Errorf("path = %q, want %q", gotPath, "/api/v3/app/installations/99/access_tokens")
	}
}

func TestTokenProvider_L01_GenerationCaptureBeforeClosure_CannotOverwriteFreshCache(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	aPaused := make(chan struct{})
	releaseA := make(chan struct{})
	bStarted := make(chan struct{})
	releaseB := make(chan struct{})
	aStarted := make(chan struct{})
	releaseAFinish := make(chan struct{})

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			// Flight B (gen 1) reaches server first while A is paused before DoChan.
			close(bStarted)
			<-releaseB
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"token":      "ghs_gen1_fresh",
				"expires_at": fixedNow.Add(1 * time.Hour).Format(time.RFC3339),
			})
			return
		}
		// Flight A (gen 0) reaches server after A is released (while cache is still empty).
		close(aStarted)
		<-releaseAFinish
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      "ghs_gen0_stale",
			"expires_at": fixedNow.Add(1 * time.Hour).Format(time.RFC3339),
		})
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(Config{
		AppID:         1,
		PrivateKeyPEM: encodePKCS1PEM(key),
		APIBaseURL:    srv.URL,
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewTokenProvider: %v", err)
	}

	tp.beforeFlight = func(installationID int64, startGen uint64) {
		if installationID == 101 && startGen == 0 {
			close(aPaused)
			<-releaseA
		}
	}

	// 1. Start Caller A (captures gen 0, pauses before singleflight closure executes).
	errChA := make(chan error, 1)
	go func() {
		_, err := tp.GetToken(context.Background(), 101)
		errChA <- err
	}()
	<-aPaused

	// 2. Invalidate installation 101 (advances gen to 1).
	tp.Invalidate(101)

	// 3. Start Caller B under gen 1; wait until B is inside its HTTP exchange (cache still empty).
	tokChB := make(chan string, 1)
	errChB := make(chan error, 1)
	go func() {
		tok, err := tp.GetToken(context.Background(), 101)
		tokChB <- tok
		errChB <- err
	}()
	<-bStarted

	// 4. Release Caller A so it enters DoChan with startGen=0 and hits the server while cache is empty.
	close(releaseA)
	<-aStarted

	// 5. Let B finish first and populate cache with ghs_gen1_fresh.
	close(releaseB)
	if errB := <-errChB; errB != nil {
		t.Fatalf("Caller B failed: %v", errB)
	}
	if gotB := <-tokChB; gotB != "ghs_gen1_fresh" {
		t.Fatalf("Caller B got %q, want %q", gotB, "ghs_gen1_fresh")
	}

	// 6. Now let stale flight A finish; p.gen[101] (1) != startGen (0), so it must NOT overwrite cache.
	close(releaseAFinish)
	if errA := <-errChA; errA != nil {
		t.Fatalf("Caller A failed: %v", errA)
	}

	// 7. Subsequent GetToken must return the cached gen-1 token (no 3rd exchange).
	tokAfter, err := tp.GetToken(context.Background(), 101)
	if err != nil {
		t.Fatalf("post-race GetToken failed: %v", err)
	}
	if tokAfter != "ghs_gen1_fresh" {
		t.Errorf("cache was overwritten by stale gen-0 flight: got %q, want %q", tokAfter, "ghs_gen1_fresh")
	}
	if calls.Load() != 2 {
		t.Errorf("expected exactly 2 HTTP exchanges, got %d", calls.Load())
	}
}

func TestTokenProvider_CustomHTTPClient_RejectsRedirects_WithoutMutatingOriginal(t *testing.T) {
	key := generateTestRSAKey(t)
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	markerErr := errors.New("caller-original-check-redirect")

	for _, tc := range []struct {
		name      string
		status    int
		crossHost bool
	}{
		{name: "302 same-host", status: http.StatusFound, crossHost: false},
		{name: "307 same-host", status: http.StatusTemporaryRedirect, crossHost: false},
		{name: "302 cross-host", status: http.StatusFound, crossHost: true},
		{name: "307 cross-host", status: http.StatusTemporaryRedirect, crossHost: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var redirected atomic.Bool
			var targetURL string

			var crossSrv *httptest.Server
			if tc.crossHost {
				crossSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					redirected.Store(true)
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(map[string]string{
						"token":      "ghs_cross_leak",
						"expires_at": fixedNow.Add(time.Hour).Format(time.RFC3339),
					})
				}))
				defer crossSrv.Close()
			}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					redirected.Store(true)
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(map[string]string{
						"token":      "ghs_same_leak",
						"expires_at": fixedNow.Add(time.Hour).Format(time.RFC3339),
					})
					return
				}
				dest := targetURL
				if !tc.crossHost {
					dest = "/redirected"
				}
				http.Redirect(w, r, dest, tc.status)
			}))
			defer srv.Close()
			if tc.crossHost {
				targetURL = crossSrv.URL + "/leak"
			}

			var origRedirectCalled atomic.Bool
			customClient := &http.Client{
				Timeout: 5 * time.Second,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					origRedirectCalled.Store(true)
					return markerErr
				},
			}

			tp, err := NewTokenProvider(Config{
				AppID:         1,
				PrivateKeyPEM: encodePKCS1PEM(key),
				APIBaseURL:    srv.URL,
				HTTPClient:    customClient,
				Now:           func() time.Time { return fixedNow },
			})
			if err != nil {
				t.Fatalf("NewTokenProvider: %v", err)
			}

			_, err = tp.GetToken(context.Background(), 505)
			if err == nil {
				t.Fatalf("expected error on redirect HTTP %d, got nil", tc.status)
			}
			if redirected.Load() {
				t.Errorf("custom client followed %s redirect", tc.name)
			}
			if origRedirectCalled.Load() {
				t.Error("caller's original CheckRedirect should have been overridden on the copy")
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("status %d", tc.status)) {
				t.Errorf("expected status %d in error, got: %v", tc.status, err)
			}
			if strings.Contains(err.Error(), "ghs_cross_leak") || strings.Contains(err.Error(), "ghs_same_leak") {
				t.Errorf("error leaked token: %v", err)
			}

			// Confirm the caller's original http.Client was NOT mutated.
			if got := customClient.CheckRedirect(nil, nil); !errors.Is(got, markerErr) {
				t.Errorf("original customClient.CheckRedirect was mutated: got %v, want %v", got, markerErr)
			}
		})
	}
}
