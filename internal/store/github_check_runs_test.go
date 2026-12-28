package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/drevci/drev/pkg/drevtypes"
	_ "modernc.org/sqlite"
)

func TestSQLite_CheckRunID_RoundTripAndOverwriteProtection(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	instID := int64(101)
	repoID := int64(202)
	run := &drevtypes.Run{
		ID:                   "run-check-1",
		PipelineID:           "acme/web",
		Status:               drevtypes.StatusPending,
		TriggeredBy:          "alice",
		CommitSHA:            "1111111111111111111111111111111111111111",
		GitHubInstallationID: &instID,
		GitHubRepoID:         &repoID,
		GitHubRepo:           "acme/web",
	}
	if err := s.CreateRun(ctx, run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	got, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.GitHubCheckRunID != nil {
		t.Fatalf("expected nil GitHubCheckRunID initially, got %d", *got.GitHubCheckRunID)
	}

	if err := s.SetRunCheckRunID(ctx, run.ID, 999001); err != nil {
		t.Fatalf("SetRunCheckRunID: %v", err)
	}

	got, err = s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun after set: %v", err)
	}
	if got.GitHubCheckRunID == nil || *got.GitHubCheckRunID != 999001 {
		t.Fatalf("GitHubCheckRunID = %v, want 999001", got.GitHubCheckRunID)
	}
	if got.GitHubInstallationID == nil || *got.GitHubInstallationID != 101 || got.GitHubRepo != "acme/web" {
		t.Errorf("existing GitHub metadata altered: %+v", got)
	}

	// Attempting to overwrite must fail with ErrCheckRunAlreadySet and preserve 999001
	err = s.SetRunCheckRunID(ctx, run.ID, 888002)
	if !errors.Is(err, ErrCheckRunAlreadySet) {
		t.Fatalf("expected ErrCheckRunAlreadySet, got %v", err)
	}
	got, _ = s.GetRun(ctx, run.ID)
	if got.GitHubCheckRunID == nil || *got.GitHubCheckRunID != 999001 {
		t.Fatalf("GitHubCheckRunID overwritten to %v, want 999001", got.GitHubCheckRunID)
	}

	// Missing run returns ErrRunNotFound
	if err := s.SetRunCheckRunID(ctx, "missing-run", 123); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("expected ErrRunNotFound, got %v", err)
	}
}

func TestSQLite_CheckRunID_LegacyUpgrade(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_check_run.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE runs (
			id TEXT PRIMARY KEY,
			org_id TEXT DEFAULT '',
			pipeline_name TEXT NOT NULL,
			status TEXT NOT NULL,
			triggered_by TEXT NOT NULL,
			commit_sha TEXT,
			commit_msg TEXT,
			branch TEXT,
			started_at DATETIME,
			finished_at DATETIME,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		INSERT INTO runs (id, org_id, pipeline_name, status, triggered_by)
		VALUES ('legacy-1', '', 'acme/old', 'success', 'bob');
	`)
	rawDB.Close()
	if err != nil {
		t.Fatalf("seed legacy db: %v", err)
	}

	s, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open upgraded db: %v", err)
	}
	defer s.Close()

	got, err := s.GetRun(context.Background(), "legacy-1")
	if err != nil {
		t.Fatalf("GetRun legacy: %v", err)
	}
	if got.GitHubCheckRunID != nil {
		t.Errorf("expected nil GitHubCheckRunID on legacy row, got %d", *got.GitHubCheckRunID)
	}
	if err := s.SetRunCheckRunID(context.Background(), "legacy-1", 54321); err != nil {
		t.Fatalf("SetRunCheckRunID on upgraded db: %v", err)
	}
}

func TestSQLite_CheckRunDelivery_PerClaimLeaseFencing(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	run := &drevtypes.Run{
		ID:          "run-fence-1",
		PipelineID:  "acme/web",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "alice",
	}
	if err := s.CreateRun(ctx, run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if err := s.EnqueueCheckRunDelivery(ctx, run.ID, drevtypes.StatusPending); err != nil {
		t.Fatalf("EnqueueCheckRunDelivery: %v", err)
	}

	// Claim A with an already-expired lease duration (-1s) so Claim B can reclaim immediately.
	claimedA, err := s.ClaimDueCheckRunDeliveries(ctx, -1*time.Second, 10)
	if err != nil || len(claimedA) != 1 {
		t.Fatalf("Claim A = %+v, err=%v", claimedA, err)
	}
	tokenA := claimedA[0].LeaseToken
	if tokenA == "" {
		t.Fatal("expected non-empty tokenA")
	}

	// Claim B reclaims the expired delivery and receives a different token B.
	claimedB, err := s.ClaimDueCheckRunDeliveries(ctx, 30*time.Second, 10)
	if err != nil || len(claimedB) != 1 {
		t.Fatalf("Claim B = %+v, err=%v", claimedB, err)
	}
	tokenB := claimedB[0].LeaseToken
	if tokenB == "" || tokenB == tokenA {
		t.Fatalf("expected distinct tokenB, got %q (tokenA=%q)", tokenB, tokenA)
	}

	// Stale token A must be rejected by both CompleteCheckRunDelivery and RetryCheckRunDelivery.
	if err := s.CompleteCheckRunDelivery(ctx, run.ID, tokenA, drevtypes.StatusPending); !errors.Is(err, ErrStaleCheckRunLease) {
		t.Fatalf("CompleteCheckRunDelivery(tokenA) = %v, want ErrStaleCheckRunLease", err)
	}
	if err := s.RetryCheckRunDelivery(ctx, run.ID, tokenA, time.Now().UTC(), "stale"); !errors.Is(err, ErrStaleCheckRunLease) {
		t.Fatalf("RetryCheckRunDelivery(tokenA) = %v, want ErrStaleCheckRunLease", err)
	}

	// Claim B can complete using token B.
	if err := s.CompleteCheckRunDelivery(ctx, run.ID, tokenB, drevtypes.StatusPending); err != nil {
		t.Fatalf("CompleteCheckRunDelivery(tokenB) = %v", err)
	}
}
