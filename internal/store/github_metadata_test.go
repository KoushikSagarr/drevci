package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/drevci/drev/pkg/drevtypes"
)

func int64Ptr(v int64) *int64 { return &v }

func TestSQLite_FreshDB_HasGitHubMetadataColumns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "fresh.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	cols, err := getExistingColumns(context.Background(), s.db, "runs")
	if err != nil {
		t.Fatalf("getExistingColumns: %v", err)
	}
	for _, col := range []string{"github_installation_id", "github_repo_id", "github_repo"} {
		if !cols[col] {
			t.Errorf("expected column %q on fresh runs table", col)
		}
	}
}

func TestSQLite_ExistingDBUpgrade_PreservesLegacyRecords(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	// Create a pre-008 runs table without github_* columns.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE runs (
			id TEXT PRIMARY KEY,
			org_id TEXT NOT NULL DEFAULT '',
			pipeline_name TEXT NOT NULL,
			status TEXT NOT NULL,
			triggered_by TEXT NOT NULL DEFAULT 'api',
			commit_sha TEXT,
			commit_msg TEXT,
			branch TEXT,
			started_at DATETIME,
			finished_at DATETIME,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			failure_reason TEXT,
			interrupted_stage TEXT,
			cancellation_requested_at DATETIME
		);
		INSERT INTO runs (id, pipeline_name, status, triggered_by)
		VALUES ('legacy-run-1', 'legacy-pipe', 'success', 'cli');
	`)
	if err != nil {
		rawDB.Close()
		t.Fatalf("seeding legacy db: %v", err)
	}
	rawDB.Close()

	// Reopen via store.Open to trigger migrateSQLite.
	s, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open upgraded db: %v", err)
	}
	defer s.Close()

	legacy, err := s.GetRun(context.Background(), "legacy-run-1")
	if err != nil {
		t.Fatalf("GetRun legacy: %v", err)
	}
	if legacy.Status != drevtypes.StatusSuccess || legacy.PipelineID != "legacy-pipe" {
		t.Errorf("unexpected legacy run: %+v", legacy)
	}
	if legacy.GitHubInstallationID != nil || legacy.GitHubRepoID != nil || legacy.GitHubRepo != "" {
		t.Errorf("expected nil/empty GitHub metadata on legacy run, got (%v, %v, %q)",
			legacy.GitHubInstallationID, legacy.GitHubRepoID, legacy.GitHubRepo)
	}
}

func TestSQLite_GitHubMetadata_RoundTrip_Update_And_DuplicateDelivery(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()

	// 1. Run without GitHub metadata
	plainRun := &drevtypes.Run{
		ID:          "run-plain",
		PipelineID:  "plain-pipe",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if err := s.CreateRun(ctx, plainRun); err != nil {
		t.Fatalf("CreateRun plain: %v", err)
	}
	gotPlain, err := s.GetRun(ctx, "run-plain")
	if err != nil {
		t.Fatalf("GetRun plain: %v", err)
	}
	if gotPlain.GitHubInstallationID != nil || gotPlain.GitHubRepoID != nil || gotPlain.GitHubRepo != "" {
		t.Errorf("expected nil/empty metadata for plain run, got %+v", gotPlain)
	}

	// 2. Run with complete GitHub metadata via CreateRunWithDelivery
	delivery := &drevtypes.WebhookDelivery{
		DeliveryID: "deliv-gh-1",
		EventType:  "push",
		Repo:       "KoushikSagarr/drevci",
		RunID:      "run-gh-1",
	}
	ghRun := &drevtypes.Run{
		ID:                   "run-gh-1",
		PipelineID:           "KoushikSagarr/drevci",
		Status:               drevtypes.StatusPending,
		TriggeredBy:          "KoushikSagarr",
		GitHubInstallationID: int64Ptr(9001),
		GitHubRepoID:         int64Ptr(424242),
		GitHubRepo:           "KoushikSagarr/drevci",
	}
	if err := s.CreateRunWithDelivery(ctx, delivery, ghRun, nil, `{"name":"p"}`); err != nil {
		t.Fatalf("CreateRunWithDelivery: %v", err)
	}

	gotGH, err := s.GetRun(ctx, "run-gh-1")
	if err != nil {
		t.Fatalf("GetRun gh: %v", err)
	}
	if gotGH.GitHubInstallationID == nil || *gotGH.GitHubInstallationID != 9001 {
		t.Errorf("GitHubInstallationID = %v, want 9001", gotGH.GitHubInstallationID)
	}
	if gotGH.GitHubRepoID == nil || *gotGH.GitHubRepoID != 424242 {
		t.Errorf("GitHubRepoID = %v, want 424242", gotGH.GitHubRepoID)
	}
	if gotGH.GitHubRepo != "KoushikSagarr/drevci" {
		t.Errorf("GitHubRepo = %q, want %q", gotGH.GitHubRepo, "KoushikSagarr/drevci")
	}

	// 3. ListRuns preserves metadata
	listed, err := s.ListRuns(ctx, 10)
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	var found bool
	for _, r := range listed {
		if r.ID == "run-gh-1" {
			found = true
			if r.GitHubInstallationID == nil || *r.GitHubInstallationID != 9001 {
				t.Errorf("ListRuns missing GitHubInstallationID: %+v", r)
			}
		}
	}
	if !found {
		t.Error("run-gh-1 not found in ListRuns")
	}

	// 4. Status updates preserve GitHub metadata
	if err := s.UpdateRunStatus(ctx, "run-gh-1", drevtypes.StatusRunning); err != nil {
		t.Fatalf("UpdateRunStatus running: %v", err)
	}
	if err := s.UpdateRunStatus(ctx, "run-gh-1", drevtypes.StatusSuccess); err != nil {
		t.Fatalf("UpdateRunStatus success: %v", err)
	}
	afterUpdate, err := s.GetRun(ctx, "run-gh-1")
	if err != nil {
		t.Fatalf("GetRun after update: %v", err)
	}
	if afterUpdate.GitHubInstallationID == nil || *afterUpdate.GitHubInstallationID != 9001 ||
		afterUpdate.GitHubRepoID == nil || *afterUpdate.GitHubRepoID != 424242 ||
		afterUpdate.GitHubRepo != "KoushikSagarr/drevci" {
		t.Errorf("metadata lost after status update: %+v", afterUpdate)
	}

	// 5. Duplicate delivery must not overwrite original run's metadata
	dupDelivery := &drevtypes.WebhookDelivery{
		DeliveryID: "deliv-gh-1",
		EventType:  "push",
		Repo:       "attacker/other",
		RunID:      "run-gh-dup",
	}
	dupRun := &drevtypes.Run{
		ID:                   "run-gh-dup",
		PipelineID:           "attacker/other",
		Status:               drevtypes.StatusPending,
		GitHubInstallationID: int64Ptr(99999),
		GitHubRepoID:         int64Ptr(11111),
		GitHubRepo:           "attacker/other",
	}
	err = s.CreateRunWithDelivery(ctx, dupDelivery, dupRun, nil, `{"name":"p"}`)
	if !errors.Is(err, ErrDuplicateDelivery) {
		t.Fatalf("expected ErrDuplicateDelivery, got: %v", err)
	}
	stillOriginal, err := s.GetRun(ctx, "run-gh-1")
	if err != nil {
		t.Fatalf("GetRun original: %v", err)
	}
	if *stillOriginal.GitHubInstallationID != 9001 || stillOriginal.GitHubRepo != "KoushikSagarr/drevci" {
		t.Errorf("duplicate delivery altered original metadata: %+v", stillOriginal)
	}
}
