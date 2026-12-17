package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/drevci/drev/internal/parser"
	"github.com/drevci/drev/pkg/drevtypes"
)

const defaultPipelineFile = ".drev.yml"

// ExecuteValidate validates a pipeline YAML file offline using parser.ParseFile.
// It returns 0 on success and 1 on any read or validation failure.
func ExecuteValidate(path string, out, errOut io.Writer) int {
	if out == nil {
		out = os.Stdout
	}
	if errOut == nil {
		errOut = os.Stderr
	}
	if strings.TrimSpace(path) == "" {
		path = defaultPipelineFile
	}

	p, err := parser.ParseFile(path)
	if err != nil {
		fmt.Fprintf(errOut, "✗ Invalid pipeline (%s): %v\n", path, err)
		return 1
	}

	fmt.Fprintf(out, "✓ Pipeline %q is valid (%d job(s))\n", p.Name, len(p.Jobs))
	return 0
}

// CancelConfig configures an API-backed run cancellation request.
type CancelConfig struct {
	ServerURL string
	Token     string
	RunID     string
	Timeout   time.Duration
	Client    *http.Client
	Out       io.Writer
	ErrOut    io.Writer
}

type cancelRunningResponse struct {
	ID                      string `json:"id"`
	Status                  string `json:"status"`
	CancellationRequested   bool   `json:"cancellation_requested"`
	CancellationRequestedAt string `json:"cancellation_requested_at"`
	Message                 string `json:"message"`
}

type cancelErrorResponse struct {
	Error  string `json:"error"`
	Status string `json:"status,omitempty"`
}

// ExecuteCancel sends POST /api/v1/runs/{runID}/cancel to the Drev daemon.
// It returns 0 on 200 OK or 202 Accepted, and 1 on all errors or rejections.
func ExecuteCancel(ctx context.Context, cfg CancelConfig) int {
	if cfg.Out == nil {
		cfg.Out = os.Stdout
	}
	if cfg.ErrOut == nil {
		cfg.ErrOut = os.Stderr
	}

	runID := strings.TrimSpace(cfg.RunID)
	if runID == "" {
		fmt.Fprintln(cfg.ErrOut, "Error: run ID cannot be empty")
		return 1
	}

	baseURL, err := url.Parse(strings.TrimSpace(cfg.ServerURL))
	if err != nil || baseURL.Scheme == "" || baseURL.Host == "" {
		fmt.Fprintf(cfg.ErrOut, "Error: invalid server URL %q\n", cfg.ServerURL)
		return 1
	}
	rawPrefix := strings.TrimRight(baseURL.EscapedPath(), "/")
	pathPrefix := strings.TrimRight(baseURL.Path, "/")
	baseURL.Path = pathPrefix + "/api/v1/runs/" + runID + "/cancel"
	baseURL.RawPath = rawPrefix + "/api/v1/runs/" + url.PathEscape(runID) + "/cancel"
	targetURL := baseURL.String()

	httpClient := cfg.Client
	if httpClient == nil {
		httpClient = client
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, nil)
	if err != nil {
		fmt.Fprintf(cfg.ErrOut, "Error creating cancel request: %v\n", err)
		return 1
	}

	tok := cfg.Token
	if tok == "" {
		tok = os.Getenv("DREV_TOKEN")
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	res, err := httpClient.Do(req)
	if err != nil {
		errMsg := err.Error()
		if tok != "" {
			errMsg = strings.ReplaceAll(errMsg, tok, "[REDACTED]")
		}
		fmt.Fprintf(cfg.ErrOut, "Error requesting cancellation: %s\n", errMsg)
		return 1
	}
	defer res.Body.Close()

	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		fmt.Fprintf(cfg.ErrOut, "Error reading cancel response: %v\n", err)
		return 1
	}

	switch res.StatusCode {
	case http.StatusOK:
		var run drevtypes.Run
		if err := json.Unmarshal(bodyBytes, &run); err != nil || run.Status == "" {
			fmt.Fprintf(cfg.ErrOut, "Error decoding cancel response (HTTP 200): invalid run payload\n")
			return 1
		}
		id := run.ID
		if id == "" {
			id = runID
		}
		if run.Status == drevtypes.StatusCancelled {
			fmt.Fprintf(cfg.Out, "✓ Run %s cancelled (status: %s)\n", id, run.Status)
		} else {
			fmt.Fprintf(cfg.Out, "✓ Run %s status: %s\n", id, run.Status)
		}
		return 0

	case http.StatusAccepted:
		var accepted cancelRunningResponse
		if err := json.Unmarshal(bodyBytes, &accepted); err != nil || accepted.ID == "" {
			fmt.Fprintf(cfg.ErrOut, "Error decoding cancel response (HTTP 202): invalid accepted payload\n")
			return 1
		}
		if accepted.CancellationRequestedAt != "" {
			fmt.Fprintf(cfg.Out, "✓ Cancellation requested for run %s (status: %s, requested_at: %s)\n",
				accepted.ID, accepted.Status, accepted.CancellationRequestedAt)
		} else {
			fmt.Fprintf(cfg.Out, "✓ Cancellation requested for run %s (status: %s)\n",
				accepted.ID, accepted.Status)
		}
		return 0

	default:
		msg := strings.TrimSpace(string(bodyBytes))
		var errResp cancelErrorResponse
		if len(bodyBytes) > 0 && json.Unmarshal(bodyBytes, &errResp) == nil && errResp.Error != "" {
			msg = errResp.Error
		}
		if msg == "" {
			msg = http.StatusText(res.StatusCode)
		}
		if tok != "" {
			msg = strings.ReplaceAll(msg, tok, "[REDACTED]")
		}
		fmt.Fprintf(cfg.ErrOut, "✗ Cancel failed (HTTP %d): %s\n", res.StatusCode, msg)
		return 1
	}
}
