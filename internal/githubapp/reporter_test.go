package githubapp

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/pkg/drevtypes"
)

func newTestReporterEnv(t *testing.T, handler http.HandlerFunc) (*store.SQLiteStore, *CheckRunReporter) {
	t.Helper()
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	_, cc := newTestChecksServerAndClient(t, handler)
	rep := NewCheckRunReporter(s, cc, "https://ci.example.com")
	return s, rep
}

func seedGitHubRun(t *testing.T, s store.Store, id string, status drevtypes.RunStatus) {
	t.Helper()
	instID := int64(42)
	repoID := int64(99)
	run := &drevtypes.Run{
		ID:                   id,
		PipelineID:           "acme/web",
		Status:               status,
		TriggeredBy:          "alice",
		CommitSHA:            "1111111111111111111111111111111111111111",
		GitHubInstallationID: &instID,
		GitHubRepoID:         &repoID,
		GitHubRepo:           "acme/web",
	}
	if err := s.CreateRun(context.Background(), run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
}

func TestCheckRunReporter_FullLifecycle(t *testing.T) {
	var mu sync.Mutex
	var events []string

	s, rep := newTestReporterEnv(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Path == "/repos/acme/web/check-runs" {
			var req CreateCheckRunRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			events = append(events, "POST:"+req.Status+":"+req.Conclusion)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(CheckRunResponse{ID: 7001, Name: req.Name, Status: req.Status})
			return
		}
		if r.Method == http.MethodPatch && r.URL.Path == "/repos/acme/web/check-runs/7001" {
			var req UpdateCheckRunRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			events = append(events, "PATCH:"+req.Status+":"+req.Conclusion)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(CheckRunResponse{ID: 7001, Name: req.Name, Status: req.Status, Conclusion: req.Conclusion})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})

	ctx := context.Background()
	seedGitHubRun(t, s, "run-life-1", drevtypes.StatusPending)

	// 1. Pending -> queued (POST)
	if err := s.EnqueueCheckRunDelivery(ctx, "run-life-1", drevtypes.StatusPending); err != nil {
		t.Fatalf("Enqueue pending: %v", err)
	}
	rep.ReconcileOnce(ctx)

	// 2. Running -> in_progress (PATCH)
	if err := s.UpdateRunStatus(ctx, "run-life-1", drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus running: %v", err)
	}
	if err := s.EnqueueCheckRunDelivery(ctx, "run-life-1", drevtypes.StatusRunning); err != nil {
		t.Fatalf("Enqueue running: %v", err)
	}
	rep.ReconcileOnce(ctx)

	// 3. Success -> completed/success (PATCH)
	if err := s.UpdateRunStatus(ctx, "run-life-1", drevtypes.StatusSuccess); err != nil {
		t.Fatalf("UpdateRunStatus success: %v", err)
	}
	if err := s.EnqueueCheckRunDelivery(ctx, "run-life-1", drevtypes.StatusSuccess); err != nil {
		t.Fatalf("Enqueue success: %v", err)
	}
	rep.ReconcileOnce(ctx)

	mu.Lock()
	defer mu.Unlock()
	want := []string{"POST:queued:", "PATCH:in_progress:", "PATCH:completed:success"}
	if len(events) != len(want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Errorf("events[%d] = %q, want %q", i, events[i], want[i])
		}
	}
}

func TestCheckRunReporter_FailureAndCancellationOutcomes(t *testing.T) {
	var mu sync.Mutex
	var lastConclusion string

	s, rep := newTestReporterEnv(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var req CreateCheckRunRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		lastConclusion = req.Conclusion
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(CheckRunResponse{ID: 8001, Name: req.Name, Status: req.Status, Conclusion: req.Conclusion})
	})

	ctx := context.Background()
	seedGitHubRun(t, s, "run-fail-1", drevtypes.StatusFailed)
	_ = s.EnqueueCheckRunDelivery(ctx, "run-fail-1", drevtypes.StatusFailed)
	rep.ReconcileOnce(ctx)
	mu.Lock()
	if lastConclusion != "failure" {
		t.Errorf("failed run conclusion = %q, want failure", lastConclusion)
	}
	mu.Unlock()

	seedGitHubRun(t, s, "run-cancel-1", drevtypes.StatusCancelled)
	_ = s.EnqueueCheckRunDelivery(ctx, "run-cancel-1", drevtypes.StatusCancelled)
	rep.ReconcileOnce(ctx)
	mu.Lock()
	if lastConclusion != "cancelled" {
		t.Errorf("cancelled run conclusion = %q, want cancelled", lastConclusion)
	}
	mu.Unlock()
}

func TestCheckRunReporter_TransientFailureAndRetry(t *testing.T) {
	var calls atomic.Int32
	s, rep := newTestReporterEnv(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(CheckRunResponse{ID: 9001, Name: "Drev CI", Status: "queued"})
	})

	ctx := context.Background()
	seedGitHubRun(t, s, "run-retry-1", drevtypes.StatusPending)
	_ = s.EnqueueCheckRunDelivery(ctx, "run-retry-1", drevtypes.StatusPending)

	// First attempt fails with 500
	rep.ReconcileOnce(ctx)
	got, _ := s.GetRun(ctx, "run-retry-1")
	if got.GitHubCheckRunID != nil {
		t.Fatalf("expected nil CheckRunID after 500, got %d", *got.GitHubCheckRunID)
	}

	// Re-enqueue / simulate backoff elapsed
	_ = s.EnqueueCheckRunDelivery(ctx, "run-retry-1", drevtypes.StatusPending)
	rep.ReconcileOnce(ctx)
	got, _ = s.GetRun(ctx, "run-retry-1")
	if got.GitHubCheckRunID == nil || *got.GitHubCheckRunID != 9001 {
		t.Fatalf("expected CheckRunID 9001 after retry, got %v", got.GitHubCheckRunID)
	}
}

func TestCheckRunReporter_SkipsIneligibleRuns(t *testing.T) {
	var calls atomic.Int32
	s, rep := newTestReporterEnv(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	})

	ctx := context.Background()
	legacy := &drevtypes.Run{
		ID:          "run-legacy-1",
		PipelineID:  "manual",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "bob",
	}
	if err := s.CreateRun(ctx, legacy); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	_ = s.EnqueueCheckRunDelivery(ctx, "run-legacy-1", drevtypes.StatusPending)
	rep.ReconcileOnce(ctx)

	if calls.Load() != 0 {
		t.Errorf("expected 0 GitHub API calls for legacy run, got %d", calls.Load())
	}
}

func TestCheckRunReporter_StartStopAndShutdown(t *testing.T) {
	_, rep := newTestReporterEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	ctx, cancel := context.WithCancel(context.Background())
	rep.Start(ctx)
	rep.Notify()
	cancel()
	done := make(chan struct{})
	go func() {
		rep.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("CheckRunReporter.Stop did not return after context cancellation")
	}
}

func TestSplitOwnerRepo(t *testing.T) {
	if o, r, ok := splitOwnerRepo("acme/web"); !ok || o != "acme" || r != "web" {
		t.Errorf("unexpected splitOwnerRepo(acme/web): %q %q %v", o, r, ok)
	}
	if _, _, ok := splitOwnerRepo("invalid"); ok {
		t.Error("expected false for invalid repo")
	}
	if _, _, ok := splitOwnerRepo("../evil"); ok {
		t.Error("expected false for path traversal")
	}
	_ = strings.TrimSpace
}
