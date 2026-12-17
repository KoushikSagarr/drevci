package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drevci/drev/internal/api"
	"github.com/drevci/drev/internal/notify"
	"github.com/drevci/drev/internal/parser"
	"github.com/drevci/drev/internal/pool"
	"github.com/drevci/drev/internal/queue"
	"github.com/drevci/drev/internal/scheduler"
	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/internal/streamer"
	"github.com/drevci/drev/internal/webhook"
	"github.com/drevci/drev/internal/workspace"
	"github.com/drevci/drev/pkg/drevtypes"
)

// TestE2E_RunningPipeline_CancelViaAPI exercises the full cancellation stack:
// Authenticated API trigger -> Queue -> Pool -> Claim -> ExecutionRegistry -> Scheduler ->
// Workspace -> Synchronized Mock Runner -> POST /api/v1/runs/{id}/cancel ->
// Context Cancellation -> Workspace Cleanup -> Store Finalization -> Terminal Notification.
func TestE2E_RunningPipeline_CancelViaAPI(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "e2e-cancel.db")
	logDir := filepath.Join(dir, "logs")
	wsRoot := filepath.Join(dir, "workspaces")

	s, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })

	// Set up terminal notification capture server
	notifReceived := make(chan string, 1)
	var notifOnce sync.Once
	notifSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		notifOnce.Do(func() {
			notifReceived <- string(body)
		})
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(notifSrv.Close)

	notif := notify.New(notify.NotificationConfig{
		SlackWebhookURL: notifSrv.URL,
		Enabled:         true,
	})

	jobStarted := make(chan struct{})
	runnerCanceled := make(chan struct{})
	var startOnce, cancelOnce sync.Once

	mr := &mockJobRunner{
		runJobFunc: func(ctx context.Context, run *drevtypes.Run, job *drevtypes.Job, w *workspace.Workspace, logWriter io.Writer) error {
			if job.Name == "job1" {
				startOnce.Do(func() { close(jobStarted) })
				<-ctx.Done()
				cancelOnce.Do(func() { close(runnerCanceled) })
				return ctx.Err()
			}
			return nil
		},
	}

	q := queue.New(10)
	stream := streamer.New(logDir)
	sched := scheduler.New(mr, s, scheduler.WithWorkspaceDir(wsRoot))
	wp := pool.New(1, q, sched, s, notif)
	p := parser.NewParser()
	wh := webhook.New(s, q, p, stream, "e2e-secret", t.TempDir())

	t.Setenv("DREV_API_TOKENS", "e2e-cancel-token")
	h := api.New(s, sched, p, stream, q, 1, wh, logDir, true)
	h.SetRegistry(wp.Registry())

	apiSrv := httptest.NewServer(h.Routes())
	t.Cleanup(apiSrv.Close)

	poolCtx, poolCancel := context.WithCancel(context.Background())
	wp.Start(poolCtx)
	t.Cleanup(func() {
		poolCancel()
		wp.Stop()
	})

	// 1. Trigger a 2-job DAG pipeline through the real API endpoint
	ymlPath := filepath.Join(dir, "pipeline.yml")
	pipelineYAML := `name: e2e-running-cancel
jobs:
  - name: job1
    image: alpine
    steps:
      - name: wait
        run: sleep 60
  - name: job2
    depends_on: [job1]
    image: alpine
    steps:
      - name: after
        run: echo should-not-run
`
	if err := os.WriteFile(ymlPath, []byte(pipelineYAML), 0644); err != nil {
		t.Fatalf("writing pipeline yaml: %v", err)
	}

	trigBody, _ := json.Marshal(map[string]string{"pipeline_path": ymlPath})
	trigReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/pipelines/trigger", bytes.NewReader(trigBody))
	trigReq.Header.Set("Authorization", "Bearer e2e-cancel-token")
	trigReq.Header.Set("Content-Type", "application/json")

	trigRes, err := http.DefaultClient.Do(trigReq)
	if err != nil {
		t.Fatalf("trigger request failed: %v", err)
	}
	trigRespBytes, _ := io.ReadAll(trigRes.Body)
	trigRes.Body.Close()
	if trigRes.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted on trigger, got %d (body: %s)", trigRes.StatusCode, string(trigRespBytes))
	}

	var trigResp map[string]string
	if err := json.Unmarshal(trigRespBytes, &trigResp); err != nil {
		t.Fatalf("parsing trigger response: %v", err)
	}
	runID := trigResp["run_id"]
	if runID == "" {
		t.Fatal("expected non-empty run_id from trigger")
	}

	// 2. Wait until job1 is actively running in mockJobRunner and DB run status is running
	select {
	case <-jobStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for job1 to start")
	}
	waitForRunStatus(context.Background(), t, s, runID, drevtypes.StatusRunning, 3*time.Second)

	// 3. Submit POST /api/v1/runs/{id}/cancel through the real API handler
	cancelReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/runs/"+runID+"/cancel", nil)
	cancelReq.Header.Set("Authorization", "Bearer e2e-cancel-token")
	cancelRes, err := http.DefaultClient.Do(cancelReq)
	if err != nil {
		t.Fatalf("cancel request failed: %v", err)
	}
	cancelBodyBytes, _ := io.ReadAll(cancelRes.Body)
	cancelRes.Body.Close()

	// 4. Verify HTTP 202 Accepted contract
	if cancelRes.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted on cancel, got %d (body: %s)", cancelRes.StatusCode, string(cancelBodyBytes))
	}
	if ct := cancelRes.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}
	var cancelResp api.CancelRunningResponse
	if err := json.Unmarshal(cancelBodyBytes, &cancelResp); err != nil {
		t.Fatalf("parsing cancel response: %v", err)
	}
	if cancelResp.ID != runID || cancelResp.Status != string(drevtypes.StatusRunning) || !cancelResp.CancellationRequested || cancelResp.CancellationRequestedAt == "" {
		t.Errorf("unexpected cancel response: %+v", cancelResp)
	}

	// 5. Verify runner received context cancellation
	select {
	case <-runnerCanceled:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runner to observe context cancellation")
	}

	// 6. Wait for terminal cancelled state in store
	finalRun := waitForRunStatus(context.Background(), t, s, runID, drevtypes.StatusCancelled, 5*time.Second)
	if finalRun.FailureReason != drevtypes.FailureReasonCancelled {
		t.Errorf("run failure_reason = %q, want %q", finalRun.FailureReason, drevtypes.FailureReasonCancelled)
	}
	if finalRun.InterruptedStage != drevtypes.StageExecution {
		t.Errorf("run interrupted_stage = %q, want %q", finalRun.InterruptedStage, drevtypes.StageExecution)
	}

	// Stop the pool to ensure RunPipeline (including defer w.Cleanup()) has fully exited
	poolCancel()
	wp.Stop()

	// Verify job states and that job2 never ran
	jobs, err := s.GetRunJobs(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRunJobs: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 run jobs, got %d", len(jobs))
	}
	for _, j := range jobs {
		if j.Status != drevtypes.StatusCancelled {
			t.Errorf("job %s status = %s, want %s", j.JobName, j.Status, drevtypes.StatusCancelled)
		}
	}
	for _, executed := range mr.getExecutedJobs() {
		if executed == "job2" {
			t.Error("dependent job2 should not have been executed after cancellation")
		}
	}

	// 7. Verify workspace cleanup completed
	runWsDir := filepath.Join(wsRoot, runID)
	if _, statErr := os.Stat(runWsDir); !os.IsNotExist(statErr) {
		t.Errorf("expected run workspace %s to be cleaned up, statErr=%v", runWsDir, statErr)
	}

	// 8. Verify terminal notification was delivered
	select {
	case payload := <-notifReceived:
		if !strings.Contains(strings.ToLower(payload), "cancel") {
			t.Errorf("expected cancellation details in notification payload, got: %s", payload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for terminal cancellation notification")
	}
}

// TestE2E_PendingPipeline_CancelViaAPI verifies cancelling a pending run through the real API:
// - Returns HTTP 200 with cancelled run payload.
// - Transitions run and pending jobs to cancelled (interrupted_stage = scheduling).
// - Purges the pipeline_outbox entry so workers/recoverer never execute it.
// - Preserves webhook_deliveries idempotency record.
func TestE2E_PendingPipeline_CancelViaAPI(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "e2e-pending-cancel.db")
	logDir := filepath.Join(dir, "logs")

	s, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })

	mr := &mockJobRunner{}
	q := queue.New(10)
	stream := streamer.New(logDir)
	sched := scheduler.New(mr, s)
	wp := pool.New(1, q, sched, s, notify.New(notify.NotificationConfig{Enabled: false}))
	p := parser.NewParser()
	wh := webhook.New(s, q, p, stream, "e2e-secret", t.TempDir())

	t.Setenv("DREV_API_TOKENS", "e2e-pending-token")
	h := api.New(s, sched, p, stream, q, 1, wh, logDir, false)
	h.SetRegistry(wp.Registry())

	apiSrv := httptest.NewServer(h.Routes())
	t.Cleanup(apiSrv.Close)

	// 1. Create pending run + jobs + outbox + webhook delivery atomically
	ctx := context.Background()
	runID := "e2e-pending-run-1"
	deliveryID := "e2e-delivery-pending-1"
	delivery := &drevtypes.WebhookDelivery{
		DeliveryID: deliveryID,
		EventType:  "push",
		Repo:       "drevci/example",
		RunID:      runID,
	}
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "pending-e2e-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "webhook",
		Branch:      "main",
		CommitSHA:   "abc123def456",
	}
	runJobs := []*drevtypes.RunJob{
		{ID: "e2e-pj-1", RunID: runID, JobName: "build", Status: drevtypes.StatusPending},
		{ID: "e2e-pj-2", RunID: runID, JobName: "test", Status: drevtypes.StatusPending},
	}
	spec := `{"name":"pending-e2e-pipe","jobs":[{"name":"build","image":"alpine","steps":[{"name":"s","run":"echo hi"}]}]}`
	if err := s.CreateRunWithDelivery(ctx, delivery, run, runJobs, spec); err != nil {
		t.Fatalf("CreateRunWithDelivery: %v", err)
	}

	// Confirm outbox entry exists prior to cancellation
	outboxBefore, err := s.GetPendingOutbox(ctx, 10)
	if err != nil {
		t.Fatalf("GetPendingOutbox: %v", err)
	}
	if len(outboxBefore) != 1 || outboxBefore[0].RunID != runID {
		t.Fatalf("expected 1 outbox entry for %s before cancel, got %+v", runID, outboxBefore)
	}

	// 2. Cancel through the real API handler before any worker executes
	req, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/runs/"+runID+"/cancel", nil)
	req.Header.Set("Authorization", "Bearer e2e-pending-token")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("cancel request: %v", err)
	}
	bodyBytes, _ := io.ReadAll(res.Body)
	res.Body.Close()

	// 3. Verify HTTP 200 and cancelled run/job states
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (body: %s)", res.StatusCode, string(bodyBytes))
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	var cancelledRun drevtypes.Run
	if err := json.Unmarshal(bodyBytes, &cancelledRun); err != nil {
		t.Fatalf("unmarshal cancelled run: %v", err)
	}
	if cancelledRun.Status != drevtypes.StatusCancelled {
		t.Errorf("status = %s, want %s", cancelledRun.Status, drevtypes.StatusCancelled)
	}
	if cancelledRun.FailureReason != drevtypes.FailureReasonCancelled {
		t.Errorf("failure_reason = %q, want %q", cancelledRun.FailureReason, drevtypes.FailureReasonCancelled)
	}
	if cancelledRun.InterruptedStage != drevtypes.StageScheduling {
		t.Errorf("interrupted_stage = %q, want %q", cancelledRun.InterruptedStage, drevtypes.StageScheduling)
	}

	jobsAfter, err := s.GetRunJobs(ctx, runID)
	if err != nil {
		t.Fatalf("GetRunJobs: %v", err)
	}
	for _, j := range jobsAfter {
		if j.Status != drevtypes.StatusCancelled {
			t.Errorf("job %s status = %s, want %s", j.JobName, j.Status, drevtypes.StatusCancelled)
		}
	}

	// 4. Verify pipeline outbox entry is removed
	outboxAfter, err := s.GetPendingOutbox(ctx, 10)
	if err != nil {
		t.Fatalf("GetPendingOutbox after cancel: %v", err)
	}
	if len(outboxAfter) != 0 {
		t.Errorf("expected outbox to be empty after pending cancel, got %+v", outboxAfter)
	}

	// 5. Verify runner was never invoked (and outbox recoverer + pool do not execute it)
	recoverer := pool.NewOutboxRecoverer(s, q, stream)
	if err := recoverer.Recover(ctx); err != nil {
		t.Fatalf("OutboxRecoverer.Recover: %v", err)
	}
	if q.Depth() != 0 {
		t.Errorf("expected queue depth 0 after outbox recovery of cancelled run, got %d", q.Depth())
	}
	if len(mr.getExecutedJobs()) != 0 {
		t.Errorf("expected 0 executed jobs, got %v", mr.getExecutedJobs())
	}

	// 6. Verify webhook delivery record is preserved
	persistedDelivery, err := s.GetDelivery(ctx, deliveryID)
	if err != nil {
		t.Fatalf("GetDelivery: %v", err)
	}
	if persistedDelivery == nil || persistedDelivery.DeliveryID != deliveryID || persistedDelivery.RunID != runID {
		t.Errorf("expected preserved webhook delivery %q for run %q, got %+v", deliveryID, runID, persistedDelivery)
	}
}

// TestE2E_DaemonRestart_GhostRecovery_WithCancellationIntent verifies crash recovery across
// store reopen: a running run with persisted cancellation_requested_at recovers as cancelled,
// running/pending jobs become cancelled, terminal jobs are preserved, interrupted_stage is
// deduced prior to mutation, and webhook delivery records remain intact.
func TestE2E_DaemonRestart_GhostRecovery_WithCancellationIntent(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "e2e-ghost-cancel.db")

	s1, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open (session 1): %v", err)
	}

	ctx := context.Background()
	runID := "e2e-ghost-run-1"
	deliveryID := "e2e-ghost-delivery-1"
	delivery := &drevtypes.WebhookDelivery{
		DeliveryID: deliveryID,
		EventType:  "push",
		Repo:       "drevci/example",
		RunID:      runID,
	}
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  "ghost-cancel-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "webhook",
	}
	jobs := []*drevtypes.RunJob{
		{ID: "ghost-job-done", RunID: runID, JobName: "done-job", Status: drevtypes.StatusPending},
		{ID: "ghost-job-failed", RunID: runID, JobName: "failed-job", Status: drevtypes.StatusPending},
		{ID: "ghost-job-running", RunID: runID, JobName: "active-job", Status: drevtypes.StatusPending},
		{ID: "ghost-job-pending", RunID: runID, JobName: "queued-job", Status: drevtypes.StatusPending},
	}
	spec := `{"name":"ghost-cancel-pipe","jobs":[{"name":"done-job","image":"alpine","steps":[{"name":"s","run":"echo 1"}]}]}`
	if err := s1.CreateRunWithDelivery(ctx, delivery, run, jobs, spec); err != nil {
		t.Fatalf("CreateRunWithDelivery: %v", err)
	}

	// Claim run (transitions run -> running, purges outbox)
	if err := s1.ClaimRunForExecution(ctx, runID); err != nil {
		t.Fatalf("ClaimRunForExecution: %v", err)
	}

	// Set mixed job states prior to crash
	if err := s1.UpdateRunJobStatus(ctx, "ghost-job-done", drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunJobStatus done->running: %v", err)
	}
	if err := s1.UpdateRunJobStatus(ctx, "ghost-job-done", drevtypes.StatusSuccess); err != nil {
		t.Fatalf("UpdateRunJobStatus done->success: %v", err)
	}
	if err := s1.UpdateRunJobStatus(ctx, "ghost-job-failed", drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunJobStatus failed->running: %v", err)
	}
	if err := s1.UpdateRunJobStatusWithDiagnostics(ctx, "ghost-job-failed", drevtypes.StatusFailed, drevtypes.FailureReasonCommandFailed); err != nil {
		t.Fatalf("UpdateRunJobStatus failed->failed: %v", err)
	}
	if err := s1.UpdateRunJobStatus(ctx, "ghost-job-running", drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunJobStatus active->running: %v", err)
	}

	// Persist cancellation_requested_at while running
	cancelRes, err := s1.CancelRun(ctx, runID, "")
	if err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	if !cancelRes.WasRunning || cancelRes.Run.CancellationRequestedAt == nil {
		t.Fatalf("expected WasRunning=true and CancellationRequestedAt set, got %+v", cancelRes)
	}

	// Simulate daemon crash / restart by closing and reopening the store without scheduler finalization
	if err := s1.Close(); err != nil {
		t.Fatalf("closing store session 1: %v", err)
	}

	s2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open (session 2): %v", err)
	}
	t.Cleanup(func() { s2.Close() })

	// 4. Invoke ResetGhostRuns on daemon startup
	recoveredIDs, err := s2.ResetGhostRuns(ctx)
	if err != nil {
		t.Fatalf("ResetGhostRuns: %v", err)
	}
	if len(recoveredIDs) != 1 || recoveredIDs[0] != runID {
		t.Fatalf("expected recovered IDs [%s], got %v", runID, recoveredIDs)
	}

	// 5 & 8. Verify run status, failure_reason, and pre-mutation deduced interrupted_stage
	recoveredRun, err := s2.GetRun(ctx, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if recoveredRun.Status != drevtypes.StatusCancelled {
		t.Errorf("run status = %s, want %s", recoveredRun.Status, drevtypes.StatusCancelled)
	}
	if recoveredRun.FailureReason != drevtypes.FailureReasonCancelled {
		t.Errorf("run failure_reason = %q, want %q", recoveredRun.FailureReason, drevtypes.FailureReasonCancelled)
	}
	if recoveredRun.InterruptedStage != drevtypes.StageExecution {
		t.Errorf("run interrupted_stage = %q, want %q", recoveredRun.InterruptedStage, drevtypes.StageExecution)
	}
	if recoveredRun.CancellationRequestedAt == nil {
		t.Error("expected cancellation_requested_at to remain preserved")
	}

	// 6 & 7. Verify running/pending jobs became cancelled while terminal jobs remained unchanged
	recoveredJobs, err := s2.GetRunJobs(ctx, runID)
	if err != nil {
		t.Fatalf("GetRunJobs: %v", err)
	}
	jobByName := make(map[string]*drevtypes.RunJob, len(recoveredJobs))
	for _, j := range recoveredJobs {
		jobByName[j.JobName] = j
	}

	if jobByName["done-job"].Status != drevtypes.StatusSuccess {
		t.Errorf("done-job status = %s, want %s", jobByName["done-job"].Status, drevtypes.StatusSuccess)
	}
	if jobByName["failed-job"].Status != drevtypes.StatusFailed || jobByName["failed-job"].FailureReason != drevtypes.FailureReasonCommandFailed {
		t.Errorf("failed-job = (%s, %q), want (%s, %q)", jobByName["failed-job"].Status, jobByName["failed-job"].FailureReason, drevtypes.StatusFailed, drevtypes.FailureReasonCommandFailed)
	}
	if jobByName["active-job"].Status != drevtypes.StatusCancelled || jobByName["active-job"].FailureReason != drevtypes.FailureReasonCancelled {
		t.Errorf("active-job = (%s, %q), want (%s, %q)", jobByName["active-job"].Status, jobByName["active-job"].FailureReason, drevtypes.StatusCancelled, drevtypes.FailureReasonCancelled)
	}
	if jobByName["queued-job"].Status != drevtypes.StatusCancelled || jobByName["queued-job"].FailureReason != drevtypes.FailureReasonCancelled {
		t.Errorf("queued-job = (%s, %q), want (%s, %q)", jobByName["queued-job"].Status, jobByName["queued-job"].FailureReason, drevtypes.StatusCancelled, drevtypes.FailureReasonCancelled)
	}

	// 9. Verify webhook delivery record remains intact
	persistedDelivery, err := s2.GetDelivery(ctx, deliveryID)
	if err != nil {
		t.Fatalf("GetDelivery: %v", err)
	}
	if persistedDelivery == nil || persistedDelivery.DeliveryID != deliveryID || persistedDelivery.RunID != runID {
		t.Errorf("expected preserved webhook delivery %q, got %+v", deliveryID, persistedDelivery)
	}
}
