package githubapp

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/pkg/drevtypes"
	"github.com/google/uuid"
)

const (
	defaultReporterPollInterval  = 2 * time.Second
	defaultReporterLeaseDuration = 30 * time.Second
	defaultReporterBatchSize     = 10
	maxReporterBackoff           = 5 * time.Minute
)

// CheckRunReporter asynchronously reconciles persisted Drev run states to GitHub Check Runs.
type CheckRunReporter struct {
	store            store.Store
	client           *ChecksClient
	dashboardBaseURL string
	leaseOwner       string
	pollInterval     time.Duration
	leaseDuration    time.Duration
	notifyCh         chan struct{}
	attempts         map[string]int
	mu               sync.Mutex
	wg               sync.WaitGroup
}

// NewCheckRunReporter creates a durable CheckRunReporter.
func NewCheckRunReporter(s store.Store, client *ChecksClient, dashboardBaseURL string) *CheckRunReporter {
	return &CheckRunReporter{
		store:            s,
		client:           client,
		dashboardBaseURL: strings.TrimRight(strings.TrimSpace(dashboardBaseURL), "/"),
		leaseOwner:       "reporter-" + uuid.NewString()[:8],
		pollInterval:     defaultReporterPollInterval,
		leaseDuration:    defaultReporterLeaseDuration,
		notifyCh:         make(chan struct{}, 1),
		attempts:         make(map[string]int),
	}
}

// Notify wakes the background reporter loop without blocking the caller.
func (r *CheckRunReporter) Notify() {
	if r == nil {
		return
	}
	select {
	case r.notifyCh <- struct{}{}:
	default:
	}
}

// Start launches the background reconciliation loop until ctx is cancelled.
func (r *CheckRunReporter) Start(ctx context.Context) {
	if r == nil {
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(r.pollInterval)
		defer ticker.Stop()

		// Run an immediate pass on startup to recover any pending deliveries.
		r.ReconcileOnce(ctx)

		for {
			select {
			case <-ctx.Done():
				return
			case <-r.notifyCh:
				r.ReconcileOnce(ctx)
			case <-ticker.C:
				r.ReconcileOnce(ctx)
			}
		}
	}()
}

// Stop waits for the background reconciliation loop to exit after its context is cancelled.
func (r *CheckRunReporter) Stop() {
	if r == nil {
		return
	}
	r.wg.Wait()
}

// ReconcileOnce claims and processes due Check Run deliveries.
func (r *CheckRunReporter) ReconcileOnce(ctx context.Context) {
	if r == nil || r.store == nil || r.client == nil || ctx.Err() != nil {
		return
	}

	claimed, err := r.store.ClaimDueCheckRunDeliveries(ctx, r.leaseDuration, defaultReporterBatchSize)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("[githubapp] failed to claim check run deliveries: %v", err)
		}
		return
	}

	for _, item := range claimed {
		if ctx.Err() != nil {
			return
		}
		r.reconcileRun(ctx, item.RunID, item.LeaseToken)
	}
}

func (r *CheckRunReporter) reconcileRun(ctx context.Context, runID, leaseToken string) {
	run, err := r.store.GetRun(ctx, runID)
	if err != nil {
		r.scheduleRetry(ctx, runID, leaseToken, err)
		return
	}
	if run == nil {
		_ = r.store.CompleteCheckRunDelivery(ctx, runID, leaseToken, "")
		return
	}

	owner, repo, ok := splitOwnerRepo(run.GitHubRepo)
	if !ok || run.GitHubInstallationID == nil || *run.GitHubInstallationID <= 0 || !drevtypes.IsCommitSHA(run.CommitSHA) {
		_ = r.store.CompleteCheckRunDelivery(ctx, runID, leaseToken, run.Status)
		return
	}

	jobs, _ := r.store.GetRunJobs(ctx, runID)
	status, conclusion, title, summary := mapRunToCheckRun(run, jobs)
	var detailsURL string
	if r.dashboardBaseURL != "" {
		detailsURL = fmt.Sprintf("%s/runs/%s", r.dashboardBaseURL, run.ID)
	}
	output := &CheckRunOutput{
		Title:   title,
		Summary: summary,
	}

	if run.GitHubCheckRunID == nil {
		resp, err := r.client.CreateCheckRun(ctx, *run.GitHubInstallationID, owner, repo, CreateCheckRunRequest{
			Name:       "Drev CI",
			HeadSHA:    run.CommitSHA,
			Status:     status,
			Conclusion: conclusion,
			ExternalID: run.ID,
			DetailsURL: detailsURL,
			Output:     output,
		})
		if err != nil {
			r.scheduleRetry(ctx, runID, leaseToken, err)
			return
		}
		if err := r.store.SetRunCheckRunID(ctx, run.ID, resp.ID); err != nil && !errors.Is(err, store.ErrCheckRunAlreadySet) {
			log.Printf("[githubapp] warning: created check run %d for run %s but failed to persist id: %v", resp.ID, run.ID, err)
		}
	} else {
		_, err := r.client.UpdateCheckRun(ctx, *run.GitHubInstallationID, owner, repo, *run.GitHubCheckRunID, UpdateCheckRunRequest{
			Name:       "Drev CI",
			Status:     status,
			Conclusion: conclusion,
			ExternalID: run.ID,
			DetailsURL: detailsURL,
			Output:     output,
		})
		if err != nil {
			r.scheduleRetry(ctx, runID, leaseToken, err)
			return
		}
	}

	r.mu.Lock()
	delete(r.attempts, runID)
	r.mu.Unlock()
	if err := r.store.CompleteCheckRunDelivery(ctx, runID, leaseToken, run.Status); err != nil && ctx.Err() == nil {
		log.Printf("[githubapp] warning: failed to complete check run delivery for %s: %v", runID, err)
	}
}

func (r *CheckRunReporter) scheduleRetry(ctx context.Context, runID, leaseToken string, err error) {
	if ctx.Err() != nil {
		return
	}
	r.mu.Lock()
	attempt := r.attempts[runID]
	r.attempts[runID] = attempt + 1
	r.mu.Unlock()

	backoff := 2 * time.Second << attempt
	if backoff > maxReporterBackoff || backoff <= 0 {
		backoff = maxReporterBackoff
	}
	nextAt := time.Now().UTC().Add(backoff)
	_ = r.store.RetryCheckRunDelivery(context.Background(), runID, leaseToken, nextAt, err.Error())
}

func splitOwnerRepo(fullName string) (string, string, bool) {
	parts := strings.Split(strings.TrimSpace(fullName), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.Contains(fullName, "..") {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func mapRunToCheckRun(run *drevtypes.Run, jobs []*drevtypes.RunJob) (status, conclusion, title, summary string) {
	var passed, failed, cancelled int
	for _, j := range jobs {
		switch j.Status {
		case drevtypes.StatusSuccess:
			passed++
		case drevtypes.StatusFailed:
			failed++
		case drevtypes.StatusCancelled:
			cancelled++
		}
	}

	switch run.Status {
	case drevtypes.StatusPending:
		return "queued", "", "Pipeline queued", fmt.Sprintf("Run `%s` is queued for execution.", run.ID)
	case drevtypes.StatusRunning:
		return "in_progress", "", "Pipeline running", fmt.Sprintf("Run `%s` is in progress (%d jobs).", run.ID, len(jobs))
	case drevtypes.StatusSuccess:
		return "completed", "success", "Pipeline succeeded", fmt.Sprintf("Run `%s` succeeded (%d/%d jobs passed).", run.ID, passed, len(jobs))
	case drevtypes.StatusCancelled:
		return "completed", "cancelled", "Pipeline cancelled", fmt.Sprintf("Run `%s` was cancelled (%d passed, %d cancelled).", run.ID, passed, cancelled)
	default:
		diag := ""
		if run.FailureReason != "" {
			diag = fmt.Sprintf(" Reason: %s.", run.FailureReason)
		}
		if run.InterruptedStage != "" {
			diag += fmt.Sprintf(" Stage: %s.", run.InterruptedStage)
		}
		return "completed", "failure", "Pipeline failed", fmt.Sprintf("Run `%s` failed (%d passed, %d failed).%s", run.ID, passed, failed, diag)
	}
}
