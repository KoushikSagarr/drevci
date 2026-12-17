package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/drevci/drev/internal/auth"
	"github.com/drevci/drev/internal/parser"
	"github.com/drevci/drev/internal/pool"
	"github.com/drevci/drev/internal/queue"
	"github.com/drevci/drev/internal/scheduler"
	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/internal/streamer"
	"github.com/drevci/drev/internal/webhook"
	"github.com/drevci/drev/pkg/drevtypes"
)

func assertJSONContentType(t *testing.T, res *http.Response) {
	t.Helper()
	ct := res.Header.Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}
}

func cancelRunRequest(t *testing.T, srvURL, token, runID string) (*http.Response, string) {
	t.Helper()
	url := fmt.Sprintf("%s/api/v1/runs/%s/cancel", srvURL, runID)
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		t.Fatalf("creating cancel request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("executing cancel request: %v", err)
	}
	defer res.Body.Close()
	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("reading response body: %v", err)
	}
	return res, string(bodyBytes)
}

// 1. Missing token -> 401 Unauthorized
func TestCancelAPI_MissingToken_Returns401(t *testing.T) {
	srv, _ := setupTestServer(t)
	res, body := cancelRunRequest(t, srv.URL, "", "some-run-id")

	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 Unauthorized, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)
	var errResp map[string]string
	if err := json.Unmarshal([]byte(body), &errResp); err != nil {
		t.Fatalf("parsing error response: %v", err)
	}
	if errResp["error"] != "missing token" {
		t.Errorf("expected 'missing token', got %q", errResp["error"])
	}
}

// 2. Invalid token -> 401 Unauthorized
func TestCancelAPI_InvalidToken_Returns401(t *testing.T) {
	srv, _ := setupTestServer(t)
	res, body := cancelRunRequest(t, srv.URL, "invalid-bearer-token", "some-run-id")

	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 Unauthorized, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)
	var errResp map[string]string
	if err := json.Unmarshal([]byte(body), &errResp); err != nil {
		t.Fatalf("parsing error response: %v", err)
	}
	if errResp["error"] != "invalid token" {
		t.Errorf("expected 'invalid token', got %q", errResp["error"])
	}
}

// 3. Pending run -> 200 OK, cancelled run payload, outbox purged
func TestCancelAPI_PendingRun_CancelsAtomically_Returns200(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	ymlPath := filepath.Join(t.TempDir(), "pipeline.yml")
	pipelineYAML := `name: pending-cancel-pipe
jobs:
  - name: test-job
    image: alpine
    steps:
      - name: step1
        run: echo hi
`
	if err := os.WriteFile(ymlPath, []byte(pipelineYAML), 0644); err != nil {
		t.Fatalf("writing pipeline yaml: %v", err)
	}

	// Trigger run via API to ensure outbox entry is created
	status, body := triggerTestPipeline(t, srv.URL, "test-token", ymlPath)
	if status != http.StatusAccepted {
		t.Fatalf("trigger failed: %d (body: %s)", status, body)
	}
	var triggerResp map[string]string
	if err := json.Unmarshal([]byte(body), &triggerResp); err != nil {
		t.Fatalf("parsing trigger response: %v", err)
	}
	runID := triggerResp["run_id"]

	// Verify outbox entry exists before cancel
	outboxItems, err := s.GetPendingOutbox(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingOutbox: %v", err)
	}
	var foundOutbox bool
	for _, item := range outboxItems {
		if item.RunID == runID {
			foundOutbox = true
			break
		}
	}
	if !foundOutbox {
		t.Fatal("expected pending run in outbox before cancellation")
	}

	// Cancel the pending run
	res, cancelBody := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (body: %s)", res.StatusCode, cancelBody)
	}
	assertJSONContentType(t, res)

	var cancelledRun drevtypes.Run
	if err := json.Unmarshal([]byte(cancelBody), &cancelledRun); err != nil {
		t.Fatalf("parsing cancelled run response: %v", err)
	}

	if cancelledRun.Status != drevtypes.StatusCancelled {
		t.Errorf("status = %s, want %s", cancelledRun.Status, drevtypes.StatusCancelled)
	}
	if cancelledRun.FailureReason != string(drevtypes.StatusCancelled) {
		t.Errorf("failure_reason = %s, want %s", cancelledRun.FailureReason, drevtypes.StatusCancelled)
	}
	if cancelledRun.InterruptedStage != string(drevtypes.StageScheduling) {
		t.Errorf("interrupted_stage = %s, want %s", cancelledRun.InterruptedStage, drevtypes.StageScheduling)
	}
	if cancelledRun.FinishedAt.IsZero() {
		t.Error("expected finished_at to be set on cancelled run")
	}

	// Verify outbox entry was purged
	outboxAfter, err := s.GetPendingOutbox(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingOutbox after cancel: %v", err)
	}
	for _, item := range outboxAfter {
		if item.RunID == runID {
			t.Errorf("run %s outbox entry was not purged after cancellation", runID)
		}
	}

	// Verify jobs are cancelled in store
	jobs, err := s.GetRunJobs(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRunJobs: %v", err)
	}
	for _, j := range jobs {
		if j.Status != drevtypes.StatusCancelled {
			t.Errorf("job %s status = %s, want %s", j.JobName, j.Status, drevtypes.StatusCancelled)
		}
	}
}

// 4. Running run -> 202 Accepted, intent stored, registry dispatch verified
func TestCancelAPI_RunningRun_RecordsIntent_DispatchesRegistry_Returns202(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	reg := pool.NewExecutionRegistry()
	h.SetRegistry(reg)

	runID := "run-running-test"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "running-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus to running: %v", err)
	}

	// Register cancel callback in execution registry
	var cancelDispatched atomic.Bool
	var receivedCause error
	alreadyCancelled, err := reg.Register(runID, func(cause error) {
		cancelDispatched.Store(true)
		receivedCause = cause
	})
	if err != nil {
		t.Fatalf("Registering run in registry: %v", err)
	}
	if alreadyCancelled {
		t.Fatal("expected alreadyCancelled to be false on fresh registration")
	}

	// Call cancel endpoint
	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var cancelResp CancelRunningResponse
	if err := json.Unmarshal([]byte(body), &cancelResp); err != nil {
		t.Fatalf("parsing 202 response: %v", err)
	}

	if cancelResp.ID != runID {
		t.Errorf("response ID = %s, want %s", cancelResp.ID, runID)
	}
	if cancelResp.Status != string(drevtypes.StatusRunning) {
		t.Errorf("response Status = %s, want %s", cancelResp.Status, drevtypes.StatusRunning)
	}
	if !cancelResp.CancellationRequested {
		t.Error("response CancellationRequested = false, want true")
	}
	if cancelResp.CancellationRequestedAt == "" {
		t.Error("expected non-empty CancellationRequestedAt")
	}
	if cancelResp.Message != "pipeline cancellation requested" {
		t.Errorf("response Message = %q, want 'pipeline cancellation requested'", cancelResp.Message)
	}

	// Verify registry dispatch occurred
	if !cancelDispatched.Load() {
		t.Error("expected execution registry cancel callback to be invoked")
	}
	if !errors.Is(receivedCause, context.Canceled) {
		t.Errorf("expected cancel cause to be context.Canceled, got: %v", receivedCause)
	}

	// Verify database record has cancellation_requested_at set
	dbRun, err := s.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if dbRun.CancellationRequestedAt == nil {
		t.Error("expected cancellation_requested_at to be persisted in database")
	}
}

// 5. Already-cancelled run -> 200 OK idempotently
func TestCancelAPI_AlreadyCancelledRun_Returns200_Idempotent(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	runID := "run-already-cancelled"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "cancel-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusCancelled); err != nil {
		t.Fatalf("UpdateRunStatus to cancelled: %v", err)
	}

	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for already-cancelled run, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var r drevtypes.Run
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatalf("parsing run response: %v", err)
	}
	if r.Status != drevtypes.StatusCancelled {
		t.Errorf("status = %s, want %s", r.Status, drevtypes.StatusCancelled)
	}
}

// 6. Success terminal run -> 409 Conflict
func TestCancelAPI_TerminalRun_Success_Returns409(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	runID := "run-terminal-success"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "success-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus to running: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusSuccess); err != nil {
		t.Fatalf("UpdateRunStatus to success: %v", err)
	}

	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var conflictResp CancelConflictResponse
	if err := json.Unmarshal([]byte(body), &conflictResp); err != nil {
		t.Fatalf("parsing 409 response: %v", err)
	}
	if conflictResp.Status != string(drevtypes.StatusSuccess) {
		t.Errorf("status = %s, want %s", conflictResp.Status, drevtypes.StatusSuccess)
	}
	expectedMsg := "cannot cancel run in terminal status: success"
	if conflictResp.Error != expectedMsg {
		t.Errorf("error = %q, want %q", conflictResp.Error, expectedMsg)
	}
}

// 7. Failed terminal run -> 409 Conflict
func TestCancelAPI_TerminalRun_Failed_Returns409(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	runID := "run-terminal-failed"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "failed-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusFailed); err != nil {
		t.Fatalf("UpdateRunStatus to failed: %v", err)
	}

	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var conflictResp CancelConflictResponse
	if err := json.Unmarshal([]byte(body), &conflictResp); err != nil {
		t.Fatalf("parsing 409 response: %v", err)
	}
	if conflictResp.Status != string(drevtypes.StatusFailed) {
		t.Errorf("status = %s, want %s", conflictResp.Status, drevtypes.StatusFailed)
	}
	expectedMsg := "cannot cancel run in terminal status: failed"
	if conflictResp.Error != expectedMsg {
		t.Errorf("error = %q, want %q", conflictResp.Error, expectedMsg)
	}
}

// 8. Unknown run -> 404 Not Found
func TestCancelAPI_UnknownRun_Returns404(t *testing.T) {
	srv, _ := setupTestServer(t)
	res, body := cancelRunRequest(t, srv.URL, "test-token", "non-existent-uuid-12345")

	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 Not Found, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var errResp map[string]string
	if err := json.Unmarshal([]byte(body), &errResp); err != nil {
		t.Fatalf("parsing error response: %v", err)
	}
	if errResp["error"] != "run not found" {
		t.Errorf("expected 'run not found', got %q", errResp["error"])
	}
}

// 9. Multi-tenant: Cross-tenant access returns 404 with no existence leakage
func TestCancelAPI_MultiTenant_CrossTenantAccess_Returns404(t *testing.T) {
	orgA := &drevtypes.Org{
		ID:          "org-alpha",
		Slug:        "alpha",
		Plan:        "starter",
		WorkerLimit: 2,
	}
	orgB := &drevtypes.Org{
		ID:          "org-beta",
		Slug:        "beta",
		Plan:        "pro",
		WorkerLimit: 3,
	}
	srv, _, s := setupSaaSTestServer(t, map[string]*drevtypes.Org{
		"token-alpha": orgA,
		"token-beta":  orgB,
	})

	// Create run owned by Org Alpha
	runID := "run-owned-by-alpha"
	run := &drevtypes.Run{
		ID:          runID,
		OrgID:       orgA.ID,
		PipelineID:  "alpha-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Org Beta attempts to cancel Org Alpha's run -> MUST return 404 (not 403)
	res, body := cancelRunRequest(t, srv.URL, "token-beta", runID)
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 Not Found for cross-tenant cancellation, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var errResp map[string]string
	if err := json.Unmarshal([]byte(body), &errResp); err != nil {
		t.Fatalf("parsing error response: %v", err)
	}
	if errResp["error"] != "run not found" {
		t.Errorf("expected 'run not found' (zero leakage), got %q", errResp["error"])
	}

	// Verify run in store is unchanged
	persisted, err := s.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if persisted.Status != drevtypes.StatusPending {
		t.Errorf("run status was altered by cross-tenant request: %s", persisted.Status)
	}
}

// 10. Multi-tenant: Same-tenant cancellation succeeds
func TestCancelAPI_MultiTenant_SameTenant_CancelsSuccessfully(t *testing.T) {
	orgA := &drevtypes.Org{
		ID:          "org-alpha",
		Slug:        "alpha",
		Plan:        "starter",
		WorkerLimit: 2,
	}
	srv, _, s := setupSaaSTestServer(t, map[string]*drevtypes.Org{
		"token-alpha": orgA,
	})

	runID := "run-alpha-own"
	run := &drevtypes.Run{
		ID:          runID,
		OrgID:       orgA.ID,
		PipelineID:  "alpha-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Org Alpha cancels its own run -> succeeds with 200
	res, body := cancelRunRequest(t, srv.URL, "token-alpha", runID)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (body: %s)", res.StatusCode, body)
	}

	var cancelled drevtypes.Run
	if err := json.Unmarshal([]byte(body), &cancelled); err != nil {
		t.Fatalf("parsing response: %v", err)
	}
	if cancelled.Status != drevtypes.StatusCancelled {
		t.Errorf("status = %s, want %s", cancelled.Status, drevtypes.StatusCancelled)
	}
}

// 11. Nil registry -> graceful 202 Accepted without panic or error
func TestCancelAPI_RunningRun_NilRegistry_Graceful202(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	// Explicitly ensure registry is nil
	h.SetRegistry(nil)

	runID := "run-running-nil-reg"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}

	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted with nil registry, got %d (body: %s)", res.StatusCode, body)
	}

	var cancelResp CancelRunningResponse
	if err := json.Unmarshal([]byte(body), &cancelResp); err != nil {
		t.Fatalf("parsing response: %v", err)
	}
	if !cancelResp.CancellationRequested {
		t.Error("expected CancellationRequested to be true")
	}

	dbRun, err := s.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if dbRun.CancellationRequestedAt == nil {
		t.Error("expected cancellation_requested_at to be persisted")
	}
}

// 12. Single-tenant static-token mode works for both pending and running runs
func TestCancelAPI_SingleTenant_StaticToken_Success(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	// Pending run
	runID := "run-static-pending"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (body: %s)", res.StatusCode, body)
	}

	// Running run
	runRunningID := "run-static-running"
	run2 := &drevtypes.Run{
		ID:          runRunningID,
		PipelineID:  "pipe2",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run2); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runRunningID, drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}

	res2, body2 := cancelRunRequest(t, srv.URL, "test-token", runRunningID)
	if res2.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d (body: %s)", res2.StatusCode, body2)
	}
}

// 13. Running run early cancellation intent recorded in registry when worker has not registered yet
func TestCancelAPI_RunningRun_EarlyRegistryIntent_Returns202(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	reg := pool.NewExecutionRegistry()
	h.SetRegistry(reg)

	runID := "run-early-intent-test"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}

	// Cancel arrives before worker registers
	res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d (body: %s)", res.StatusCode, body)
	}

	// Now worker registers: it must immediately observe alreadyCancelled == true
	var cancelCalled atomic.Bool
	alreadyCancelled, err := reg.Register(runID, func(cause error) {
		cancelCalled.Store(true)
	})
	if err != nil {
		t.Fatalf("Register error: %v", err)
	}
	if !alreadyCancelled {
		t.Error("expected alreadyCancelled to be true due to early intent recorded in registry")
	}
	if !cancelCalled.Load() {
		t.Error("expected worker cancel func to be invoked immediately upon registration")
	}
}

type failCancelStoreWrapper struct {
	store.Store
	failCancelErr error
}

func (w *failCancelStoreWrapper) CancelRun(ctx context.Context, runID string, orgID string) (*store.CancelResult, error) {
	if w.failCancelErr != nil {
		return nil, w.failCancelErr
	}
	return w.Store.CancelRun(ctx, runID, orgID)
}

// 14. Store failure during cancel -> 500 Internal Server Error
func TestCancelAPI_StoreFailure_Returns500(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "drev.db")
	logDir := filepath.Join(dir, "logs")

	s, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("opening store: %v", err)
	}

	simulatedErr := errors.New("simulated fatal database disk failure")
	wrapper := &failCancelStoreWrapper{
		Store:         s,
		failCancelErr: simulatedErr,
	}

	p := parser.NewParser()
	sched := scheduler.New(nil, wrapper)
	stream := streamer.New(logDir)
	q := queue.New(10)
	wh := webhook.New(wrapper, q, p, stream, "", t.TempDir())
	h := New(wrapper, sched, p, stream, q, 1, wh, logDir, false)

	server := httptest.NewServer(h.Routes())
	t.Cleanup(func() {
		server.Close()
		s.Close()
	})

	res, body := cancelRunRequest(t, server.URL, "test-token", "any-run-id")
	if res.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500 Internal Server Error, got %d (body: %s)", res.StatusCode, body)
	}
	assertJSONContentType(t, res)

	var errResp map[string]string
	if err := json.Unmarshal([]byte(body), &errResp); err != nil {
		t.Fatalf("parsing error response: %v", err)
	}
	if errResp["error"] != "internal server error" {
		t.Errorf("expected 'internal server error', got %q", errResp["error"])
	}
}

type spyCancelStoreWrapper struct {
	store.Store
	cancelCalled atomic.Bool
}

func (w *spyCancelStoreWrapper) CancelRun(ctx context.Context, runID string, orgID string) (*store.CancelResult, error) {
	w.cancelCalled.Store(true)
	return w.Store.CancelRun(ctx, runID, orgID)
}

// 15. Multi-tenant: Authenticated SaaS context with empty or whitespace OrgID fails closed without calling store.CancelRun
func TestCancelAPI_MultiTenant_EmptyOrgID_FailsClosed_WithoutCallingStore(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "drev.db")

	s, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("opening store: %v", err)
	}
	t.Cleanup(func() {
		s.Close()
	})

	spyStore := &spyCancelStoreWrapper{Store: s}
	srvSpy, _, _ := setupSaaSTestServerWithWrapper(t, map[string]*drevtypes.Org{
		"token-empty": {ID: "", Slug: "empty", Plan: "pro", WorkerLimit: 2},
		"token-space": {ID: "   ", Slug: "space", Plan: "pro", WorkerLimit: 2},
	}, spyStore)

	for _, tok := range []string{"token-empty", "token-space"} {
		res, body := cancelRunRequest(t, srvSpy.URL, tok, "any-run-id")
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("token %q: expected 401 Unauthorized, got %d (body: %s)", tok, res.StatusCode, body)
		}
		assertJSONContentType(t, res)
		var errResp map[string]string
		if err := json.Unmarshal([]byte(body), &errResp); err != nil {
			t.Fatalf("parsing error response: %v", err)
		}
		if errResp["error"] != "invalid tenant credentials: empty organization id" {
			t.Errorf("unexpected error message: %q", errResp["error"])
		}
	}

	if spyStore.cancelCalled.Load() {
		t.Error("store.CancelRun was called despite empty SaaS OrgID")
	}
}

func setupSaaSTestServerWithWrapper(t *testing.T, orgsByToken map[string]*drevtypes.Org, base store.Store) (*httptest.Server, *Handler, store.Store) {
	t.Helper()
	logDir := filepath.Join(t.TempDir(), "logs")
	orgsByTokenHash := make(map[string]*drevtypes.Org)
	for token, org := range orgsByToken {
		orgsByTokenHash[auth.HashToken(token)] = org
	}
	wrapper := &saasTestStore{
		Store:           base,
		orgsByTokenHash: orgsByTokenHash,
	}
	p := parser.NewParser()
	sched := scheduler.New(nil, wrapper)
	stream := streamer.New(logDir)
	t.Setenv("DREV_API_TOKENS", "static-test-token")
	q := queue.New(10)
	wh := webhook.New(wrapper, q, p, stream, "", t.TempDir())
	h := New(wrapper, sched, p, stream, q, 1, wh, logDir, false)
	server := httptest.NewServer(h.Routes())
	t.Cleanup(func() {
		server.Close()
	})
	return server, h, base
}

// 16. Repeated & concurrent cancellation on a running run with AlreadyPending intent
func TestCancelAPI_RunningRun_RepeatedAndConcurrentRequests_Returns202(t *testing.T) {
	srv, h := setupTestServer(t)
	s := h.store

	reg := pool.NewExecutionRegistry()
	h.SetRegistry(reg)

	runID := "run-running-repeated"
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "repeated-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.UpdateRunStatus(context.Background(), runID, drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}

	var cancelCount atomic.Int32
	if _, err := reg.Register(runID, func(cause error) {
		cancelCount.Add(1)
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// First request sets cancellation_requested_at
	res1, body1 := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res1.StatusCode != http.StatusAccepted {
		t.Fatalf("first cancel: expected 202 Accepted, got %d (body: %s)", res1.StatusCode, body1)
	}
	assertJSONContentType(t, res1)

	var resp1 CancelRunningResponse
	if err := json.Unmarshal([]byte(body1), &resp1); err != nil {
		t.Fatalf("parsing first response: %v", err)
	}
	if !resp1.CancellationRequested || resp1.CancellationRequestedAt == "" {
		t.Fatalf("unexpected first response: %+v", resp1)
	}

	// Second sequential request hits CancelResult.AlreadyPending == true
	res2, body2 := cancelRunRequest(t, srv.URL, "test-token", runID)
	if res2.StatusCode != http.StatusAccepted {
		t.Fatalf("second cancel: expected 202 Accepted, got %d (body: %s)", res2.StatusCode, body2)
	}
	assertJSONContentType(t, res2)

	var resp2 CancelRunningResponse
	if err := json.Unmarshal([]byte(body2), &resp2); err != nil {
		t.Fatalf("parsing second response: %v", err)
	}
	if resp2.ID != runID || resp2.Status != string(drevtypes.StatusRunning) || !resp2.CancellationRequested {
		t.Errorf("unexpected second response: %+v", resp2)
	}
	if resp2.CancellationRequestedAt != resp1.CancellationRequestedAt {
		t.Errorf("CancellationRequestedAt changed on repeat: %q vs %q", resp2.CancellationRequestedAt, resp1.CancellationRequestedAt)
	}
	if resp2.Message != "pipeline cancellation requested" {
		t.Errorf("unexpected message: %q", resp2.Message)
	}

	// Concurrent repeated requests
	const concurrency = 8
	var wg sync.WaitGroup
	wg.Add(concurrency)
	errs := make(chan string, concurrency)

	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			res, body := cancelRunRequest(t, srv.URL, "test-token", runID)
			if res.StatusCode != http.StatusAccepted {
				errs <- fmt.Sprintf("expected 202, got %d (body: %s)", res.StatusCode, body)
				return
			}
			if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				errs <- fmt.Sprintf("expected application/json, got %q", ct)
				return
			}
			var r CancelRunningResponse
			if err := json.Unmarshal([]byte(body), &r); err != nil {
				errs <- fmt.Sprintf("unmarshal error: %v", err)
				return
			}
			if r.CancellationRequestedAt != resp1.CancellationRequestedAt || !r.CancellationRequested {
				errs <- fmt.Sprintf("inconsistent concurrent response: %+v", r)
			}
		}()
	}
	wg.Wait()
	close(errs)

	for errMsg := range errs {
		t.Error(errMsg)
	}

	if cancelCount.Load() < 1 {
		t.Error("expected registry cancel callback to have been invoked")
	}
	if !reg.IsActive(runID) {
		t.Error("expected run to remain safely registered until worker unregisters")
	}
}
