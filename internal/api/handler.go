package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/drevci/drev/internal/auth"
	"github.com/drevci/drev/internal/parser"
	"github.com/drevci/drev/internal/pool"
	"github.com/drevci/drev/internal/queue"
	"github.com/drevci/drev/internal/scheduler"
	"github.com/drevci/drev/internal/secrets"
	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/internal/streamer"
	"github.com/drevci/drev/internal/webhook"
	"github.com/drevci/drev/pkg/drevtypes"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
)

type Handler struct {
	store                store.Store
	scheduler            *scheduler.Scheduler
	parser               *parser.Parser
	logDir               string
	streamer             *streamer.LogStreamer
	queue                *queue.Queue
	workers              int
	webhookHandler       *webhook.GitHubHandler
	notificationsEnabled bool
	logger               *log.Logger
	registry             *pool.ExecutionRegistry
	secretsCipher        *secrets.Cipher
}

// SetLogger sets a custom logger for request logging (e.g. for testing).
func (h *Handler) SetLogger(l *log.Logger) {
	h.logger = l
}

// SetRegistry sets the execution registry used for runtime cancellation dispatch.
// It is a startup-time dependency setter and must be called before serving requests.
func (h *Handler) SetRegistry(reg *pool.ExecutionRegistry) {
	h.registry = reg
}

func New(
	store store.Store,
	scheduler *scheduler.Scheduler,
	parser *parser.Parser,
	streamer *streamer.LogStreamer,
	q *queue.Queue,
	workers int,
	webhookHandler *webhook.GitHubHandler,
	logDir string,
	notificationsEnabled bool,
) *Handler {
	return &Handler{
		store:                store,
		scheduler:            scheduler,
		parser:               parser,
		logDir:               logDir,
		streamer:             streamer,
		queue:                q,
		workers:              workers,
		webhookHandler:       webhookHandler,
		notificationsEnabled: notificationsEnabled,
	}
}

func (h *Handler) Routes() http.Handler {
	r := chi.NewRouter()

	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			if r.Method == "OPTIONS" {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	})

	logger := h.logger
	if logger == nil {
		logger = log.New(os.Stdout, "", log.LstdFlags)
	}
	r.Use(middleware.RequestLogger(&SanitizedLogFormatter{Logger: logger}))
	r.Use(middleware.Recoverer)

	r.Get("/api/v1/health", h.health)
	r.Get("/api/v1/queue", h.queueStatus)

	r.Post("/webhooks/github", h.webhookHandler.Handle)

	r.Group(func(r chi.Router) {
		tokensStr := os.Getenv("DREV_API_TOKENS")
		var tokens []string
		if tokensStr != "" {
			tokens = strings.Split(tokensStr, ",")
		} else {
			tokens = []string{"test-token"} // default fallback for local dev
		}

		// Build a DB-backed token lookup for SaaS mode
		dbLookup := auth.TokenLookup(func(ctx context.Context, tokenHash string) (string, string, string, int, error) {
			org, err := h.store.GetOrgFromToken(ctx, tokenHash)
			if err != nil {
				return "", "", "", 0, err
			}
			return org.ID, org.Slug, org.Plan, org.WorkerLimit, nil
		})

		r.Use(auth.Middleware(auth.Config{Tokens: tokens}, dbLookup))

		r.Post("/api/v1/pipelines/trigger", h.trigger)
		r.Get("/api/v1/runs", h.listRuns)
		r.Get("/api/v1/runs/{runID}", h.getRun)
		r.Post("/api/v1/runs/{runID}/cancel", h.cancelRun)
		r.Put("/api/v1/secrets/{name}", h.putSecret)
		r.Get("/api/v1/secrets", h.listSecrets)
		r.Delete("/api/v1/secrets/{name}", h.deleteSecret)
		r.Get("/api/v1/runs/{runID}/jobs", h.getRunJobs)
		r.Get("/api/v1/runs/{runID}/logs", h.getRunLogs)
		r.Get("/api/v1/org", h.getOrg)
		r.Get("/api/v1/stats", h.getStats)
	})

	return r
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":                "ok",
		"version":               "0.2.0",
		"notifications_enabled": h.notificationsEnabled,
	})
}

func (h *Handler) queueStatus(w http.ResponseWriter, r *http.Request) {
	depth := 0
	if h.queue != nil {
		depth = h.queue.Depth()
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"depth":   depth,
		"workers": h.workers,
		"status":  "healthy",
	})
}

type TriggerRequest struct {
	PipelinePath string            `json:"pipeline_path"`
	Env          map[string]string `json:"env"`
}

func (h *Handler) trigger(w http.ResponseWriter, r *http.Request) {
	var req TriggerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	pipeline, err := parser.ParseFile(req.PipelinePath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if pipeline.Env == nil {
		pipeline.Env = make(map[string]string)
	}
	for k, v := range req.Env {
		pipeline.Env[k] = v
	}

	// ── Multi-tenant: extract org context ─────────────────────────────────
	org := auth.GetOrgContext(r)

	workerLimit := 0
	if org != nil {
		workerLimit = org.WorkerLimit
	}

	// Fail closed if authenticated SaaS context has empty OrgID when worker limit is configured
	if org != nil && workerLimit > 0 && strings.TrimSpace(org.OrgID) == "" {
		log.Printf("[api] reject trigger: authenticated SaaS context has empty OrgID")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{
			"error": "invalid tenant credentials: empty organization id",
		})
		return
	}

	runID := uuid.New().String()
	run := &drevtypes.Run{
		ID:          runID,
		PipelineID:  pipeline.Name,
		Status:      drevtypes.StatusPending,
		TriggeredBy: "api",
	}
	if org != nil {
		run.OrgID = org.OrgID
	}

	createdJobIDs := make([]string, 0, len(pipeline.Jobs))
	runJobs := make([]*drevtypes.RunJob, 0, len(pipeline.Jobs))
	for _, job := range pipeline.Jobs {
		jobID := uuid.New().String()
		rj := &drevtypes.RunJob{
			ID:      jobID,
			RunID:   runID,
			JobName: job.Name,
			Status:  drevtypes.StatusPending,
		}
		runJobs = append(runJobs, rj)
		createdJobIDs = append(createdJobIDs, jobID)
	}

	pipelineSpecBytes, err := json.Marshal(pipeline)
	if err != nil {
		log.Printf("[api] failed to marshal pipeline spec for run %s: %v", runID, err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	// Atomic capacity reservation and creation with durable outbox record
	if err := h.store.CreateRunWithLimit(r.Context(), run, runJobs, workerLimit, string(pipelineSpecBytes)); err != nil {
		if errors.Is(err, store.ErrWorkerLimitExceeded) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			json.NewEncoder(w).Encode(map[string]string{
				"error": fmt.Sprintf("worker limit reached for your plan (%s: %d workers)", org.Plan, org.WorkerLimit),
			})
			return
		}
		if errors.Is(err, store.ErrOrgNotFound) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			json.NewEncoder(w).Encode(map[string]string{
				"error": "organization not found",
			})
			return
		}
		log.Printf("[api] failed to create run with limit for org %q: %v", run.OrgID, err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	logW, err := h.streamer.Writer(runID)
	if err != nil {
		log.Printf("[api] failed to create log writer for run %s: %v", runID, err)
		if failErr := h.store.FailRunWithDelivery(context.Background(), runID, createdJobIDs, ""); failErr != nil {
			log.Printf("[api] failed atomic cleanup for run %s after streamer error: %v", runID, failErr)
		}
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	if err := h.queue.Enqueue(&queue.Job{
		RunID:      runID,
		Pipeline:   pipeline,
		LogWriter:  logW,
		EnqueuedAt: time.Now(),
	}); err != nil {
		log.Printf("[api] run %s rejected: %v", runID, err)
		fmt.Fprintf(logW, "[drev] pipeline rejected: %v\n", err)
		logW.Close()
		if failErr := h.store.FailRunWithDelivery(context.Background(), runID, createdJobIDs, ""); failErr != nil {
			log.Printf("[api] failed atomic cleanup for run %s after queue rejection: %v", runID, failErr)
		}
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	// Record usage asynchronously
	if org != nil {
		go func() {
			if err := h.store.RecordUsage(context.Background(), org.OrgID, "pipeline_run", runID); err != nil {
				log.Printf("[api] usage record error: %v", err)
			}
		}()
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"run_id": runID,
		"status": string(drevtypes.StatusPending),
	})
}

func (h *Handler) listRuns(w http.ResponseWriter, r *http.Request) {
	limit := 20
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
		if l > 100 {
			l = 100
		}
		limit = l
	}

	var (
		runs []*drevtypes.Run
		err  error
	)

	// Filter by org when authenticated in SaaS mode
	org := auth.GetOrgContext(r)
	if org != nil {
		runs, err = h.store.ListRunsByOrg(r.Context(), org.OrgID, limit)
	} else {
		runs, err = h.store.ListRuns(r.Context(), limit)
	}

	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if runs == nil {
		runs = []*drevtypes.Run{}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(runs)
}

func (h *Handler) getRun(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	run, err := h.store.GetRun(r.Context(), runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(run)
}

// CancelRunningResponse represents the response when cancellation intent is accepted for a running run.
type CancelRunningResponse struct {
	ID                      string `json:"id"`
	Status                  string `json:"status"`
	CancellationRequested   bool   `json:"cancellation_requested"`
	CancellationRequestedAt string `json:"cancellation_requested_at"`
	Message                 string `json:"message"`
}

// CancelConflictResponse represents the response when attempting to cancel a terminal run.
type CancelConflictResponse struct {
	Error  string `json:"error"`
	Status string `json:"status"`
}

func (h *Handler) cancelRun(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if strings.TrimSpace(runID) == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"error": "run not found",
		})
		return
	}

	org := auth.GetOrgContext(r)
	var orgID string
	if org != nil {
		if strings.TrimSpace(org.OrgID) == "" {
			log.Printf("[api] reject cancelRun: authenticated SaaS context has empty OrgID")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "invalid tenant credentials: empty organization id",
			})
			return
		}
		orgID = org.OrgID
	}

	cancelRes, err := h.store.CancelRun(r.Context(), runID, orgID)
	if err == nil && cancelRes != nil && cancelRes.Run != nil && cancelRes.Run.Status == drevtypes.StatusCancelled {
		_ = h.store.EnqueueCheckRunDelivery(context.Background(), runID, drevtypes.StatusCancelled)
	}
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "run not found",
			})
			return
		}
		if errors.Is(err, store.ErrRunAlreadyTerminal) {
			var status string
			if run, getErr := h.store.GetRun(r.Context(), runID); getErr == nil && run != nil {
				status = string(run.Status)
			}
			if status == "" {
				if strings.Contains(err.Error(), string(drevtypes.StatusSuccess)) {
					status = string(drevtypes.StatusSuccess)
				} else if strings.Contains(err.Error(), string(drevtypes.StatusFailed)) {
					status = string(drevtypes.StatusFailed)
				} else {
					status = "terminal"
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(CancelConflictResponse{
				Error:  fmt.Sprintf("cannot cancel run in terminal status: %s", status),
				Status: status,
			})
			return
		}

		log.Printf("[api] cancelRun error for run %s: %v", runID, err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"error": "internal server error",
		})
		return
	}

	if cancelRes.WasRunning {
		if h.registry != nil {
			dispatched, regErr := h.registry.Cancel(runID, context.Canceled)
			if regErr != nil {
				log.Printf("[api] warning: execution registry cancel dispatch for run %s: %v", runID, regErr)
			} else if !dispatched {
				log.Printf("[api] execution registry recorded early cancellation intent for run %s", runID)
			}
		} else {
			log.Printf("[api] warning: execution registry is nil, runtime cancellation not dispatched for run %s", runID)
		}

		cancelReqAt := time.Now().UTC().Format(time.RFC3339)
		if cancelRes.Run != nil && cancelRes.Run.CancellationRequestedAt != nil {
			cancelReqAt = cancelRes.Run.CancellationRequestedAt.UTC().Format(time.RFC3339)
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(CancelRunningResponse{
			ID:                      runID,
			Status:                  string(drevtypes.StatusRunning),
			CancellationRequested:   true,
			CancellationRequestedAt: cancelReqAt,
			Message:                 "pipeline cancellation requested",
		})
		return
	}

	// Pending run cancelled or already cancelled (idempotent)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(cancelRes.Run)
}

func (h *Handler) getRunJobs(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, err := h.store.GetRun(r.Context(), runID); err != nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	jobs, err := h.store.GetRunJobs(r.Context(), runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if jobs == nil {
		jobs = []*drevtypes.RunJob{}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(jobs)
}

// getOrg returns the current org's details and monthly usage stats.
// GET /api/v1/org
func (h *Handler) getOrg(w http.ResponseWriter, r *http.Request) {
	org := auth.GetOrgContext(r)
	if org == nil {
		http.Error(w, "org context not available (single-tenant mode)", http.StatusNotFound)
		return
	}

	orgData, err := h.store.GetOrgByID(r.Context(), org.OrgID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	runsThisMonth, err := h.store.GetMonthlyUsage(r.Context(), org.OrgID)
	if err != nil {
		log.Printf("[api] usage fetch error: %v", err)
		runsThisMonth = 0
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"org": map[string]interface{}{
			"id":           orgData.ID,
			"name":         orgData.Name,
			"slug":         orgData.Slug,
			"plan":         orgData.Plan,
			"worker_limit": orgData.WorkerLimit,
		},
		"usage": map[string]interface{}{
			"runs_this_month": runsThisMonth,
		},
	})
}

// OverviewStatsResponse represents the consolidated operational metrics response.
type OverviewStatsResponse struct {
	QueueDepth           int              `json:"queue_depth"`
	WorkerCapacity       int              `json:"worker_capacity"`
	QueueStatus          string           `json:"queue_status"`
	SampleLimit          int              `json:"sample_limit"`
	CompletedSampleCount int              `json:"completed_sample_count"`
	DurationSampleCount  int              `json:"duration_sample_count"`
	SucceededCount       int              `json:"succeeded_count"`
	FailedCount          int              `json:"failed_count"`
	CancelledCount       int              `json:"cancelled_count"`
	PassRate             *int             `json:"pass_rate"`
	MeanDurationSec      *int             `json:"mean_duration_sec"`
	RecentFailures       []*drevtypes.Run `json:"recent_failures"`
	ActiveRunsCount      int              `json:"active_runs_count"`
	TotalRunsCount       int              `json:"total_runs_count"`
}

func (h *Handler) getStats(w http.ResponseWriter, r *http.Request) {
	limit := 25
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
		if l > 100 {
			l = 100
		} else if l < 1 {
			l = 1
		}
		limit = l
	}

	orgID := ""
	org := auth.GetOrgContext(r)
	if org != nil {
		orgID = org.OrgID
	}

	stats, err := h.store.GetRunStats(r.Context(), orgID, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	queueDepth := 0
	if h.queue != nil {
		queueDepth = h.queue.Depth()
	}

	failures := stats.RecentFailures
	if failures == nil {
		failures = make([]*drevtypes.Run, 0)
	}

	resp := OverviewStatsResponse{
		QueueDepth:           queueDepth,
		WorkerCapacity:       h.workers,
		QueueStatus:          "healthy",
		SampleLimit:          stats.SampleLimit,
		CompletedSampleCount: stats.CompletedSampleCount,
		DurationSampleCount:  stats.DurationSampleCount,
		SucceededCount:       stats.SucceededCount,
		FailedCount:          stats.FailedCount,
		CancelledCount:       stats.CancelledCount,
		PassRate:             stats.PassRate,
		MeanDurationSec:      stats.MeanDurationSec,
		RecentFailures:       failures,
		ActiveRunsCount:      stats.ActiveRunsCount,
		TotalRunsCount:       stats.TotalRunsCount,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// ─── SSE log streaming ────────────────────────────────────────────────────────

type sseWriter struct {
	w  http.ResponseWriter
	fl http.Flusher
}

func (sw *sseWriter) Write(p []byte) (n int, err error) {
	str := string(p)
	str = strings.TrimSuffix(str, "\n")
	if str != "" {
		fmt.Fprintf(sw.w, "data: %s\n\n", str)
		if sw.fl != nil {
			sw.fl.Flush()
		}
	}
	return len(p), nil
}

func (h *Handler) getRunLogs(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")

	// 1. Verify existence against authoritative database before writing headers
	run, err := h.store.GetRun(r.Context(), runID)
	if err != nil || run == nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	fl, _ := w.(http.Flusher)
	sw := &sseWriter{w: w, fl: fl}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	if run.Status == drevtypes.StatusRunning || run.Status == drevtypes.StatusPending {
		go func() {
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					currentRun, err := h.store.GetRun(context.Background(), runID)
					if err != nil || (currentRun.Status != drevtypes.StatusRunning && currentRun.Status != drevtypes.StatusPending) {
						cancel()
						return
					}
				}
			}
		}()
		_ = h.streamer.Tail(ctx, runID, sw)
	} else {
		// Terminal run: stream existing file contents directly without polling
		if rdr, err := h.streamer.Reader(runID); err == nil {
			defer rdr.Close()
			buf := make([]byte, 4096)
			var lineBuf []byte
			for {
				n, readErr := rdr.Read(buf)
				if n > 0 {
					lineBuf = append(lineBuf, buf[:n]...)
					for {
						idx := bytes.IndexByte(lineBuf, '\n')
						if idx == -1 {
							break
						}
						sw.Write(lineBuf[:idx+1])
						lineBuf = lineBuf[idx+1:]
					}
				}
				if readErr != nil {
					break
				}
			}
			if len(lineBuf) > 0 {
				sw.Write(lineBuf)
			}
		}
	}

	// Re-check run state in case it transitioned during tailing
	if run.Status == drevtypes.StatusRunning || run.Status == drevtypes.StatusPending {
		if updatedRun, err := h.store.GetRun(context.Background(), runID); err == nil && updatedRun != nil {
			run = updatedRun
		}
	}

	if run.FailureReason == drevtypes.FailureReasonInterruptedByDaemonRestart {
		ts := time.Now().UTC().Format(time.RFC3339)
		if !run.FinishedAt.IsZero() {
			ts = run.FinishedAt.Format(time.RFC3339)
		}
		diagnosticMsg := fmt.Sprintf(
			"[drev] RUN INTERRUPTED: Pipeline execution was interrupted by daemon termination during stage %q. Recovered at %s.",
			run.InterruptedStage,
			ts,
		)
		fmt.Fprintf(sw, "%s\n", diagnosticMsg)
	}
}
