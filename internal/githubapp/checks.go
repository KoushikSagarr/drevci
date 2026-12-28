package githubapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// CheckRunOutput represents the optional output summary on a GitHub Check Run.
type CheckRunOutput struct {
	Title   string `json:"title"`
	Summary string `json:"summary"`
}

// CreateCheckRunRequest is the payload for POST /repos/{owner}/{repo}/check-runs.
type CreateCheckRunRequest struct {
	Name       string          `json:"name"`
	HeadSHA    string          `json:"head_sha"`
	Status     string          `json:"status,omitempty"`
	Conclusion string          `json:"conclusion,omitempty"`
	ExternalID string          `json:"external_id,omitempty"`
	DetailsURL string          `json:"details_url,omitempty"`
	Output     *CheckRunOutput `json:"output,omitempty"`
}

// UpdateCheckRunRequest is the payload for PATCH /repos/{owner}/{repo}/check-runs/{check_run_id}.
type UpdateCheckRunRequest struct {
	Name       string          `json:"name,omitempty"`
	Status     string          `json:"status,omitempty"`
	Conclusion string          `json:"conclusion,omitempty"`
	ExternalID string          `json:"external_id,omitempty"`
	DetailsURL string          `json:"details_url,omitempty"`
	Output     *CheckRunOutput `json:"output,omitempty"`
}

// CheckRunResponse represents the relevant fields returned by GitHub's Check Runs API.
type CheckRunResponse struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

// ChecksClient is a minimal GitHub REST client for creating and updating Check Runs.
type ChecksClient struct {
	provider   *TokenProvider
	baseURL    string
	httpClient *http.Client
}

// NewChecksClient creates a ChecksClient backed by the given TokenProvider.
func NewChecksClient(provider *TokenProvider) (*ChecksClient, error) {
	if provider == nil {
		return nil, errors.New("token provider is required")
	}
	baseURL := DefaultAPIBaseURL
	if provider.apiBaseURL != nil {
		if s := strings.TrimRight(provider.apiBaseURL.String(), "/"); s != "" {
			baseURL = s
		}
	}
	var client *http.Client
	if provider.httpClient != nil {
		copied := *provider.httpClient
		copied.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		client = &copied
	} else {
		client = &http.Client{
			Timeout: DefaultHTTPTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &ChecksClient{
		provider:   provider,
		baseURL:    baseURL,
		httpClient: client,
	}, nil
}

// CreateCheckRun creates a new Check Run for the given repository and commit SHA.
func (c *ChecksClient) CreateCheckRun(ctx context.Context, installationID int64, owner, repo string, req CreateCheckRunRequest) (*CheckRunResponse, error) {
	if installationID <= 0 {
		return nil, ErrInvalidInstallationID
	}
	owner = strings.TrimSpace(owner)
	repo = strings.TrimSpace(repo)
	if owner == "" || repo == "" {
		return nil, errors.New("repository owner and name are required")
	}
	if strings.TrimSpace(req.Name) == "" {
		return nil, errors.New("check run name is required")
	}
	if strings.TrimSpace(req.HeadSHA) == "" {
		return nil, errors.New("check run head_sha is required")
	}

	endpoint := fmt.Sprintf("%s/repos/%s/%s/check-runs", c.baseURL, url.PathEscape(owner), url.PathEscape(repo))
	return c.doCheckRunRequest(ctx, installationID, http.MethodPost, endpoint, req)
}

// UpdateCheckRun updates an existing Check Run by ID.
func (c *ChecksClient) UpdateCheckRun(ctx context.Context, installationID int64, owner, repo string, checkRunID int64, req UpdateCheckRunRequest) (*CheckRunResponse, error) {
	if installationID <= 0 {
		return nil, ErrInvalidInstallationID
	}
	owner = strings.TrimSpace(owner)
	repo = strings.TrimSpace(repo)
	if owner == "" || repo == "" {
		return nil, errors.New("repository owner and name are required")
	}
	if checkRunID <= 0 {
		return nil, errors.New("check run ID must be a positive integer")
	}

	endpoint := fmt.Sprintf("%s/repos/%s/%s/check-runs/%d", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), checkRunID)
	return c.doCheckRunRequest(ctx, installationID, http.MethodPatch, endpoint, req)
}

func (c *ChecksClient) doCheckRunRequest(ctx context.Context, installationID int64, method, endpoint string, payload interface{}) (*CheckRunResponse, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal check run request: %w", err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		token, err := c.provider.GetToken(ctx, installationID)
		if err != nil {
			return nil, fmt.Errorf("failed to obtain installation token: %w", err)
		}

		req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return nil, fmt.Errorf("failed to build check run request: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-GitHub-Api-Version", gitHubAPIVersion)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("check run request failed: %w", err)
		}

		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()

		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			c.provider.Invalidate(installationID)
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("github check run API returned status %d", resp.StatusCode)
		}
		if readErr != nil {
			return nil, fmt.Errorf("failed to read check run response: %w", readErr)
		}

		var out CheckRunResponse
		if err := json.Unmarshal(respBody, &out); err != nil {
			return nil, fmt.Errorf("failed to decode check run response: %w", err)
		}
		if out.ID <= 0 {
			return nil, errors.New("github check run response missing valid id")
		}
		return &out, nil
	}

	return nil, errors.New("github check run API returned status 401 after token refresh")
}
