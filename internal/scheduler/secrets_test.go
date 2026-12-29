package scheduler

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"strings"
	"testing"

	"github.com/drevci/drev/internal/secrets"
	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/internal/workspace"
	"github.com/drevci/drev/pkg/drevtypes"
)

type captureSecretRunner struct {
	fn func(ctx context.Context, run *drevtypes.Run, job *drevtypes.Job, w *workspace.Workspace, logWriter io.Writer) error
}

func (r *captureSecretRunner) RunJob(ctx context.Context, run *drevtypes.Run, job *drevtypes.Job, w *workspace.Workspace, logWriter io.Writer) error {
	return r.fn(ctx, run, job, w, logWriter)
}

func newTestSchedulerCipher(t *testing.T) *secrets.Cipher {
	t.Helper()
	key := make([]byte, secrets.KeySizeBytes)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	c, err := secrets.NewCipher(key, secrets.DefaultKeyVersion)
	if err != nil {
		t.Fatalf("NewCipher: %v", err)
	}
	return c
}

func TestScheduler_SecretsInjectionRedactionAndPrecedence(t *testing.T) {
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	cipher := newTestSchedulerCipher(t)
	scope := store.SecretScope{OrgID: "", Repo: "acme/web"}
	if _, err := s.SetSecret(ctx, cipher, scope, "API_TOKEN", "ghs_secret_token_99"); err != nil {
		t.Fatalf("SetSecret: %v", err)
	}

	var seenEnv string
	var logBuf bytes.Buffer
	runner := &captureSecretRunner{
		fn: func(_ context.Context, _ *drevtypes.Run, job *drevtypes.Job, _ *workspace.Workspace, lw io.Writer) error {
			seenEnv = job.Env["API_TOKEN"]
			// Split secret across two writes to verify chunk-boundary redaction
			_, _ = lw.Write([]byte("token=ghs_secret_"))
			_, _ = lw.Write([]byte("token_99 done\n"))
			return nil
		},
	}

	sched := New(runner, s, WithWorkspaceDir(t.TempDir()))
	sched.SetSecretsCipher(cipher)

	run := &drevtypes.Run{
		ID:          "run-sec-1",
		PipelineID:  "acme/web",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "alice",
		GitHubRepo:  "acme/web",
	}
	if err := s.CreateRun(ctx, run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	sharedEnv := map[string]string{"API_TOKEN": "plain-override-should-lose"}
	pipeline := &drevtypes.Pipeline{
		Name: "acme/web",
		Env:  sharedEnv,
		Jobs: []drevtypes.Job{
			{
				Name:    "build",
				Image:   "alpine",
				Secrets: []string{"API_TOKEN"},
				Steps:   []drevtypes.Step{{Name: "test", Run: "echo ok"}},
			},
		},
	}

	if err := sched.RunPipeline(ctx, pipeline, run.ID, &logBuf); err != nil {
		t.Fatalf("RunPipeline: %v", err)
	}

	if seenEnv != "ghs_secret_token_99" {
		t.Errorf("expected secret to override ordinary env, got %q", seenEnv)
	}
	if sharedEnv["API_TOKEN"] != "plain-override-should-lose" {
		t.Errorf("shared pipeline env was mutated to %q", sharedEnv["API_TOKEN"])
	}
	if strings.Contains(logBuf.String(), "ghs_secret_token_99") {
		t.Fatalf("secret leaked in logs: %q", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "token=[REDACTED] done") {
		t.Errorf("expected redacted output, got %q", logBuf.String())
	}
}

func TestScheduler_MissingSecretFailsClosed(t *testing.T) {
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	cipher := newTestSchedulerCipher(t)

	called := false
	runner := &captureSecretRunner{
		fn: func(_ context.Context, _ *drevtypes.Run, _ *drevtypes.Job, _ *workspace.Workspace, _ io.Writer) error {
			called = true
			return nil
		},
	}

	sched := New(runner, s, WithWorkspaceDir(t.TempDir()))
	sched.SetSecretsCipher(cipher)

	run := &drevtypes.Run{
		ID:          "run-sec-miss-1",
		PipelineID:  "acme/web",
		Status:      drevtypes.StatusPending,
		TriggeredBy: "alice",
		GitHubRepo:  "acme/web",
	}
	if err := s.CreateRun(ctx, run); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	pipeline := &drevtypes.Pipeline{
		Name: "acme/web",
		Jobs: []drevtypes.Job{
			{
				Name:    "build",
				Image:   "alpine",
				Secrets: []string{"DOES_NOT_EXIST"},
				Steps:   []drevtypes.Step{{Name: "test", Run: "echo ok"}},
			},
		},
	}

	if err := sched.RunPipeline(ctx, pipeline, run.ID, io.Discard); err == nil {
		t.Fatal("expected error for missing required secret")
	}
	if called {
		t.Fatal("runner must not be called when required secret is missing")
	}
}
