package githubapp

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultAPIBaseURL is the default GitHub REST API base URL.
	DefaultAPIBaseURL = "https://api.github.com"

	// DefaultHTTPTimeout is the default timeout for GitHub API requests.
	DefaultHTTPTimeout = 10 * time.Second

	// EnvAppID is the environment variable holding the GitHub App ID.
	EnvAppID = "DREV_GITHUB_APP_ID"
	// EnvPrivateKey is the environment variable holding an inline RSA private key PEM.
	EnvPrivateKey = "DREV_GITHUB_APP_PRIVATE_KEY"
	// EnvPrivateKeyFile is the environment variable holding the path to an RSA private key PEM file.
	EnvPrivateKeyFile = "DREV_GITHUB_APP_PRIVATE_KEY_FILE"
	// EnvAPIURL is the optional environment variable overriding the GitHub REST API base URL.
	EnvAPIURL = "DREV_GITHUB_API_URL"
)

// Config holds configuration for GitHub App authentication.
type Config struct {
	Enabled        bool
	AppID          int64
	PrivateKeyPEM  string
	PrivateKeyPath string
	APIBaseURL     string
	HTTPClient     *http.Client
	Now            func() time.Time
}

// LoadConfigFromEnv loads GitHub App configuration from environment variables
// without reading private key files or parsing keys until Validate/Parse is called.
func LoadConfigFromEnv() (Config, error) {
	rawAppID := strings.TrimSpace(os.Getenv(EnvAppID))
	rawKey := strings.TrimSpace(os.Getenv(EnvPrivateKey))
	rawKeyFile := strings.TrimSpace(os.Getenv(EnvPrivateKeyFile))
	apiURL := strings.TrimSpace(os.Getenv(EnvAPIURL))

	cfg := Config{
		PrivateKeyPEM:  rawKey,
		PrivateKeyPath: rawKeyFile,
		APIBaseURL:     apiURL,
	}

	if rawAppID == "" && rawKey == "" && rawKeyFile == "" {
		cfg.Enabled = false
		return cfg, nil
	}

	cfg.Enabled = true
	if rawAppID != "" {
		appID, err := strconv.ParseInt(rawAppID, 10, 64)
		if err != nil || appID <= 0 {
			return Config{}, fmt.Errorf("invalid %s: must be a positive integer", EnvAppID)
		}
		cfg.AppID = appID
	}

	if _, err := cfg.parseAndValidate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// normalizedConfig returns a validated copy of cfg along with the parsed RSA private key.
// If cfg.Enabled is false (and all credentials are empty), it returns nil key and nil error.
func (cfg Config) parseAndValidate() (*rsa.PrivateKey, error) {
	hasAppID := cfg.AppID != 0
	hasPEM := strings.TrimSpace(cfg.PrivateKeyPEM) != ""
	hasFile := strings.TrimSpace(cfg.PrivateKeyPath) != ""

	if !hasAppID && !hasPEM && !hasFile {
		return nil, nil
	}

	if cfg.AppID <= 0 {
		return nil, fmt.Errorf("invalid %s: must be a positive integer", EnvAppID)
	}
	if hasPEM && hasFile {
		return nil, fmt.Errorf("ambiguous GitHub App private key configuration: set only one of %s or %s", EnvPrivateKey, EnvPrivateKeyFile)
	}
	if !hasPEM && !hasFile {
		return nil, fmt.Errorf("incomplete GitHub App configuration: set %s or %s", EnvPrivateKey, EnvPrivateKeyFile)
	}

	if _, err := normalizeAPIBaseURL(cfg.APIBaseURL); err != nil {
		return nil, err
	}

	var pemBytes []byte
	if hasPEM {
		// Support literal "\n" escapes commonly used in single-line env vars.
		normalized := strings.ReplaceAll(cfg.PrivateKeyPEM, `\n`, "\n")
		pemBytes = []byte(normalized)
	} else {
		data, err := os.ReadFile(strings.TrimSpace(cfg.PrivateKeyPath))
		if err != nil {
			return nil, fmt.Errorf("reading GitHub App private key file: %w", err)
		}
		pemBytes = data
	}

	privKey, err := parseRSAPrivateKeyPEM(pemBytes)
	if err != nil {
		return nil, err
	}
	return privKey, nil
}

func normalizeAPIBaseURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = DefaultAPIBaseURL
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid %s: must be a valid http or https URL", EnvAPIURL)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid %s: must not contain query parameters or fragments", EnvAPIURL)
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = strings.TrimRight(u.EscapedPath(), "/")
	return u, nil
}

// parseRSAPrivateKeyPEM parses a PKCS#1 or PKCS#8 RSA private key from PEM bytes.
// Error messages never include the PEM contents.
func parseRSAPrivateKeyPEM(data []byte) (*rsa.PrivateKey, error) {
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, errors.New("GitHub App private key PEM is empty")
	}

	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("invalid GitHub App private key: failed to decode PEM block")
	}

	switch block.Type {
	case "RSA PRIVATE KEY":
		key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid GitHub App private key: failed to parse PKCS#1 RSA key")
		}
		return key, nil

	case "PRIVATE KEY":
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid GitHub App private key: failed to parse PKCS#8 key")
		}
		rsaKey, ok := parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("invalid GitHub App private key: key must be RSA")
		}
		return rsaKey, nil

	default:
		return nil, fmt.Errorf("invalid GitHub App private key: unsupported PEM block type %q", block.Type)
	}
}
