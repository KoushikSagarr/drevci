package githubapp

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	// jwtClockSkew is subtracted from iat to tolerate minor clock drift.
	jwtClockSkew = 60 * time.Second
	// jwtLifetime is added to now for exp (within GitHub's 10-minute maximum).
	jwtLifetime = 9 * time.Minute
	// tokenRefreshMargin forces refresh when cached token has <= 5 minutes remaining.
	tokenRefreshMargin = 5 * time.Minute

	gitHubAPIVersion = "2022-11-28"
)

var (
	// ErrDisabled is returned when a TokenProvider is created without credentials enabled.
	ErrDisabled = errors.New("GitHub App authentication is disabled")
	// ErrInvalidInstallationID is returned when an installation ID is not positive.
	ErrInvalidInstallationID = errors.New("installation ID must be a positive integer")
)

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	Iss string `json:"iss"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

type cachedToken struct {
	token     string
	expiresAt time.Time
}

type installationTokenResponse struct {
	Token     string `json:"token"`
	ExpiresAt string `json:"expires_at"`
}

// TokenProvider generates GitHub App JWTs and caches short-lived installation access tokens.
type TokenProvider struct {
	appID      int64
	privateKey *rsa.PrivateKey
	apiBaseURL *url.URL
	httpClient *http.Client
	now        func() time.Time

	mu    sync.Mutex
	cache map[int64]cachedToken
	gen   map[int64]uint64
	sf    singleflight.Group

	// Test hook invoked after capturing startGen and before entering singleflight.
	beforeFlight func(installationID int64, startGen uint64)
}

// NewTokenProvider validates cfg and returns a ready-to-use TokenProvider.
// If authentication is disabled (no App ID and no private key configured), it returns (nil, nil).
// Redirects are intentionally overridden on both default and caller-supplied HTTP clients (via a
// shallow copy) to return http.ErrUseLastResponse so bearer App JWTs are never forwarded.
func NewTokenProvider(cfg Config) (*TokenProvider, error) {
	privKey, err := cfg.parseAndValidate()
	if err != nil {
		return nil, err
	}
	if privKey == nil {
		return nil, nil
	}

	apiBase, err := normalizeAPIBaseURL(cfg.APIBaseURL)
	if err != nil {
		return nil, err
	}

	var httpClient *http.Client
	if cfg.HTTPClient == nil {
		httpClient = &http.Client{
			Timeout: DefaultHTTPTimeout,
		}
	} else {
		copied := *cfg.HTTPClient
		httpClient = &copied
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &TokenProvider{
		appID:      cfg.AppID,
		privateKey: privKey,
		apiBaseURL: apiBase,
		httpClient: httpClient,
		now:        nowFn,
		cache:      make(map[int64]cachedToken),
		gen:        make(map[int64]uint64),
	}, nil
}

// GenerateAppJWT mints an RS256-signed GitHub App JWT using the provider's clock.
func (p *TokenProvider) GenerateAppJWT() (string, error) {
	if p == nil || p.privateKey == nil {
		return "", ErrDisabled
	}
	return generateAppJWT(p.appID, p.privateKey, p.now())
}

func generateAppJWT(appID int64, privKey *rsa.PrivateKey, now time.Time) (string, error) {
	if appID <= 0 {
		return "", fmt.Errorf("invalid %s: must be a positive integer", EnvAppID)
	}
	if privKey == nil {
		return "", errors.New("RSA private key is required")
	}

	headerBytes, err := json.Marshal(jwtHeader{Alg: "RS256", Typ: "JWT"})
	if err != nil {
		return "", fmt.Errorf("encoding JWT header: %w", err)
	}
	claimsBytes, err := json.Marshal(jwtClaims{
		Iss: strconv.FormatInt(appID, 10),
		Iat: now.Add(-jwtClockSkew).Unix(),
		Exp: now.Add(jwtLifetime).Unix(),
	})
	if err != nil {
		return "", fmt.Errorf("encoding JWT claims: %w", err)
	}

	signingInput := base64.RawURLEncoding.EncodeToString(headerBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	digest := sha256.Sum256([]byte(signingInput))

	sig, err := rsa.SignPKCS1v15(rand.Reader, privKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", errors.New("signing GitHub App JWT failed")
	}

	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// Invalidate removes any cached token for installationID so the next GetToken
// call fetches a fresh token from GitHub.
func (p *TokenProvider) Invalidate(installationID int64) {
	if p == nil || installationID <= 0 {
		return
	}
	p.mu.Lock()
	delete(p.cache, installationID)
	p.gen[installationID]++
	p.mu.Unlock()
}

// GetToken returns a valid installation access token for installationID,
// reusing a cached token when more than 5 minutes of validity remain.
// Concurrent misses for the same installation generation are deduplicated via singleflight.
// The shared refresh detaches caller cancellation using context.WithoutCancel with a bounded
// timeout so one caller cancelling its wait cannot abort another caller's refresh.
func (p *TokenProvider) GetToken(ctx context.Context, installationID int64) (string, error) {
	if p == nil || p.privateKey == nil {
		return "", ErrDisabled
	}
	if installationID <= 0 {
		return "", ErrInvalidInstallationID
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	now := p.now()
	p.mu.Lock()
	if cached, ok := p.cache[installationID]; ok && cached.expiresAt.Sub(now) > tokenRefreshMargin {
		tok := cached.token
		p.mu.Unlock()
		return tok, nil
	}
	startGen := p.gen[installationID]
	p.mu.Unlock()

	timeout := p.httpClient.Timeout
	if timeout <= 0 {
		timeout = DefaultHTTPTimeout
	}

	if p.beforeFlight != nil {
		p.beforeFlight(installationID, startGen)
	}

	key := fmt.Sprintf("%d:%d", installationID, startGen)
	ch := p.sf.DoChan(key, func() (any, error) {
		// Re-check cache inside singleflight to handle back-to-back callers cleanly.
		nowInner := p.now()
		p.mu.Lock()
		if cached, ok := p.cache[installationID]; ok && cached.expiresAt.Sub(nowInner) > tokenRefreshMargin {
			tok := cached.token
			p.mu.Unlock()
			return tok, nil
		}
		p.mu.Unlock()

		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()

		fresh, expiresAt, fetchErr := p.exchangeInstallationToken(refreshCtx, installationID, nowInner)
		if fetchErr != nil {
			return "", fetchErr
		}

		p.mu.Lock()
		// Only cache if Invalidate was not called since startGen was captured.
		if p.gen[installationID] == startGen {
			p.cache[installationID] = cachedToken{
				token:     fresh,
				expiresAt: expiresAt,
			}
		}
		p.mu.Unlock()

		return fresh, nil
	})

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	}
}

func (p *TokenProvider) exchangeInstallationToken(ctx context.Context, installationID int64, now time.Time) (string, time.Time, error) {
	appJWT, err := generateAppJWT(p.appID, p.privateKey, now)
	if err != nil {
		return "", time.Time{}, err
	}

	endpoint := *p.apiBaseURL
	segment := strconv.FormatInt(installationID, 10)
	endpoint.Path = strings.TrimRight(p.apiBaseURL.Path, "/") + "/app/installations/" + segment + "/access_tokens"
	endpoint.RawPath = strings.TrimRight(p.apiBaseURL.EscapedPath(), "/") + "/app/installations/" + segment + "/access_tokens"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return "", time.Time{}, errors.New("creating GitHub installation token request failed")
	}
	req.Header.Set("Authorization", "Bearer "+appJWT)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", gitHubAPIVersion)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("requesting GitHub installation token failed: %s", redactSecret(err.Error(), appJWT))
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Never include raw response body in errors to avoid leaking sensitive content.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return "", time.Time{}, fmt.Errorf("GitHub installation token exchange failed with status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", time.Time{}, errors.New("reading GitHub installation token response failed")
	}

	var parsed installationTokenResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", time.Time{}, errors.New("decoding GitHub installation token response failed")
	}
	if strings.TrimSpace(parsed.Token) == "" {
		return "", time.Time{}, errors.New("GitHub installation token response contained empty token")
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, parsed.ExpiresAt)
	if err != nil {
		return "", time.Time{}, errors.New("GitHub installation token response contained invalid expires_at")
	}
	if !expiresAt.After(now) {
		return "", time.Time{}, errors.New("GitHub installation token response is already expired")
	}

	return parsed.Token, expiresAt, nil
}

func redactSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[REDACTED]")
}
