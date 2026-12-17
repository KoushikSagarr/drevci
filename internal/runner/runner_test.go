package runner

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/errdefs"
	"github.com/docker/docker/pkg/stdcopy"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/drevci/drev/internal/store"
	"github.com/drevci/drev/internal/workspace"
	"github.com/drevci/drev/pkg/drevtypes"
)

type mockStore struct {
	store.Store
}

// mockDockerClient implements DockerClient for testing without a live daemon.
type mockDockerClient struct {
	inspectFunc       func(ctx context.Context, image string) (types.ImageInspect, []byte, error)
	pullFunc          func(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error)
	containerCreateFn func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error)
	containerRemoveFn func(ctx context.Context, containerID string, options container.RemoveOptions) error
	containerStartFn  func(ctx context.Context, containerID string, options container.StartOptions) error
	containerStopFn   func(ctx context.Context, containerID string, options container.StopOptions) error
	containerListFn   func(ctx context.Context, options container.ListOptions) ([]types.Container, error)
	containerLogsFn   func(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error)
	containerWaitFn   func(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error)
}

func (m *mockDockerClient) ImageInspectWithRaw(ctx context.Context, image string) (types.ImageInspect, []byte, error) {
	if m.inspectFunc != nil {
		return m.inspectFunc(ctx, image)
	}
	return types.ImageInspect{}, nil, nil
}

func (m *mockDockerClient) ImagePull(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error) {
	if m.pullFunc != nil {
		return m.pullFunc(ctx, ref, options)
	}
	return io.NopCloser(strings.NewReader("")), nil
}

func (m *mockDockerClient) ContainerCreate(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
	if m.containerCreateFn != nil {
		return m.containerCreateFn(ctx, config, hostConfig, networkingConfig, platform, containerName)
	}
	return container.CreateResponse{ID: "mock-container-123"}, nil
}

func (m *mockDockerClient) ContainerRemove(ctx context.Context, containerID string, options container.RemoveOptions) error {
	if m.containerRemoveFn != nil {
		return m.containerRemoveFn(ctx, containerID, options)
	}
	return nil
}

func (m *mockDockerClient) ContainerStart(ctx context.Context, containerID string, options container.StartOptions) error {
	if m.containerStartFn != nil {
		return m.containerStartFn(ctx, containerID, options)
	}
	return nil
}

func (m *mockDockerClient) ContainerStop(ctx context.Context, containerID string, options container.StopOptions) error {
	if m.containerStopFn != nil {
		return m.containerStopFn(ctx, containerID, options)
	}
	return nil
}

func (m *mockDockerClient) ContainerList(ctx context.Context, options container.ListOptions) ([]types.Container, error) {
	if m.containerListFn != nil {
		return m.containerListFn(ctx, options)
	}
	return nil, nil
}

func (m *mockDockerClient) ContainerLogs(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error) {
	if m.containerLogsFn != nil {
		return m.containerLogsFn(ctx, container, options)
	}
	// Return valid multiplexed stdout stream using stdcopy format
	var buf bytes.Buffer
	w := stdcopy.NewStdWriter(&buf, stdcopy.Stdout)
	w.Write([]byte("mock container output\n"))
	return io.NopCloser(&buf), nil
}

func (m *mockDockerClient) ContainerWait(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error) {
	if m.containerWaitFn != nil {
		return m.containerWaitFn(ctx, containerID, condition)
	}
	statusCh := make(chan container.WaitResponse, 1)
	errCh := make(chan error, 1)
	statusCh <- container.WaitResponse{StatusCode: 0}
	return statusCh, errCh
}

// --- Unit Tests (No Live Docker Daemon Required) ---

func TestRunJob_ImageInspect_GenuineNotFound_TriggersPull(t *testing.T) {
	pullCalled := false
	mock := &mockDockerClient{
		inspectFunc: func(ctx context.Context, image string) (types.ImageInspect, []byte, error) {
			return types.ImageInspect{}, nil, errdefs.NotFound(errors.New("No such image: my-test-image"))
		},
		pullFunc: func(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error) {
			pullCalled = true
			jsonStream := `{"status":"Pulling from library/my-test-image"}` + "\n" + `{"status":"Digest: sha256:123"}` + "\n"
			return io.NopCloser(strings.NewReader(jsonStream)), nil
		},
	}

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "test-not-found",
		Image: "my-test-image",
		Steps: []drevtypes.Step{{Name: "s1", Run: "echo hi"}},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err := r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Fatalf("RunJob unexpected error: %v", err)
	}

	if !pullCalled {
		t.Errorf("expected ImagePull to be called for genuine not-found error, but was not")
	}

	out := buf.String()
	if !strings.Contains(out, "[drev] image not found locally, pulling: my-test-image") {
		t.Errorf("output missing pulling status message: %s", out)
	}
}

func TestRunJob_ImageInspect_NonNotFoundError_DoesNotPull(t *testing.T) {
	pullCalled := false
	mock := &mockDockerClient{
		inspectFunc: func(ctx context.Context, image string) (types.ImageInspect, []byte, error) {
			return types.ImageInspect{}, nil, errors.New("cannot connect to the Docker daemon at unix:///var/run/docker.sock")
		},
		pullFunc: func(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error) {
			pullCalled = true
			return io.NopCloser(strings.NewReader("")), nil
		},
	}

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "test-daemon-fail",
		Image: "my-test-image",
		Steps: []drevtypes.Step{{Name: "s1", Run: "echo hi"}},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err := r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err == nil {
		t.Fatal("expected error from RunJob when inspection fails with non-not-found error, got nil")
	}

	if pullCalled {
		t.Errorf("ImagePull should NOT be called on non-not-found inspect errors")
	}

	if !strings.Contains(err.Error(), "inspecting image") || !strings.Contains(err.Error(), "cannot connect to the Docker daemon") {
		t.Errorf("expected wrapped inspect error, got: %v", err)
	}
}

func TestRunJob_ImageInspect_Cached_DoesNotPull(t *testing.T) {
	pullCalled := false
	mock := &mockDockerClient{
		inspectFunc: func(ctx context.Context, image string) (types.ImageInspect, []byte, error) {
			return types.ImageInspect{ID: "sha256:localcached"}, nil, nil
		},
		pullFunc: func(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error) {
			pullCalled = true
			return io.NopCloser(strings.NewReader("")), nil
		},
	}

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "test-cached",
		Image: "cached-image:v1",
		Steps: []drevtypes.Step{{Name: "s1", Run: "echo hi"}},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err := r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Fatalf("RunJob unexpected error: %v", err)
	}

	if pullCalled {
		t.Errorf("ImagePull should NOT be called when image is cached")
	}

	out := buf.String()
	if !strings.Contains(out, "[drev] using cached image: cached-image:v1") {
		t.Errorf("output missing cached status message: %s", out)
	}
}

func TestProcessPullStream_Success(t *testing.T) {
	stream := `{"status":"Pulling fs layer","id":"e4c0d831c59c"}` + "\n" +
		`{"status":"Downloading","progressDetail":{"current":100,"total":100},"id":"e4c0d831c59c"}` + "\n" +
		`{"status":"Download complete","id":"e4c0d831c59c"}` + "\n" +
		`{"status":"Digest: sha256:abc123"}` + "\n" +
		`{"status":"Status: Downloaded newer image for alpine:latest"}` + "\n"

	var buf bytes.Buffer
	err := processPullStream(strings.NewReader(stream), &buf)
	if err != nil {
		t.Fatalf("processPullStream failed: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "e4c0d831c59c: Pulling fs layer") {
		t.Errorf("expected formatted ID/status line, got: %s", out)
	}
	if !strings.Contains(out, "Status: Downloaded newer image for alpine:latest") {
		t.Errorf("expected final status line, got: %s", out)
	}
}

func TestProcessPullStream_ErrorMessage(t *testing.T) {
	// Deprecated ErrorMessage field
	stream := `{"status":"Pulling from library/private"}` + "\n" +
		`{"error":"pull access denied, repository does not exist or may require authorization"}` + "\n"

	var buf bytes.Buffer
	err := processPullStream(strings.NewReader(stream), &buf)
	if err == nil {
		t.Fatal("expected error from processPullStream, got nil")
	}

	if !strings.Contains(err.Error(), "pull access denied") {
		t.Errorf("expected error to contain pull error message, got: %v", err)
	}
}

func TestProcessPullStream_ErrorObject(t *testing.T) {
	// Structured ErrorDetail (Error.Message and Error.Code)
	stream := `{"status":"Pulling from library/nonexistent"}` + "\n" +
		`{"errorDetail":{"message":"manifest for library/nonexistent:latest not found: manifest unknown","code":404},"error":"manifest for library/nonexistent:latest not found: manifest unknown"}` + "\n"

	var buf bytes.Buffer
	err := processPullStream(strings.NewReader(stream), &buf)
	if err == nil {
		t.Fatal("expected error from processPullStream, got nil")
	}

	if !strings.Contains(err.Error(), "manifest unknown") {
		t.Errorf("expected error to contain Error.Message, got: %v", err)
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("expected error to contain Error.Code, got: %v", err)
	}
}

func TestProcessPullStream_MalformedJSON(t *testing.T) {
	stream := `{"status":"Pulling from library/alpine"` + "\n" + `broken json`

	var buf bytes.Buffer
	err := processPullStream(strings.NewReader(stream), &buf)
	if err == nil {
		t.Fatal("expected decode error for malformed stream, got nil")
	}
	if !strings.Contains(err.Error(), "decoding pull stream") {
		t.Errorf("expected decoding pull stream error, got: %v", err)
	}
}

type errReader struct {
	err error
}

func (e *errReader) Read(p []byte) (n int, err error) {
	return 0, e.err
}

func TestProcessPullStream_ReadError(t *testing.T) {
	reader := &errReader{err: errors.New("abrupt network reset")}
	var buf bytes.Buffer
	err := processPullStream(reader, &buf)
	if err == nil {
		t.Fatal("expected read error to propagate, got nil")
	}
	if !strings.Contains(err.Error(), "abrupt network reset") {
		t.Errorf("expected error to contain underlying read error, got: %v", err)
	}
}

type errWriter struct {
	err error
}

func (e *errWriter) Write(p []byte) (n int, err error) {
	return 0, e.err
}

func TestProcessPullStream_WriterError(t *testing.T) {
	stream := `{"status":"Pulling from library/alpine"}` + "\n"
	writer := &errWriter{err: errors.New("disk write failure")}
	err := processPullStream(strings.NewReader(stream), writer)
	if err == nil {
		t.Fatal("expected writer error to propagate, got nil")
	}
	if !strings.Contains(err.Error(), "disk write failure") {
		t.Errorf("expected error to contain writer error, got: %v", err)
	}
}

// --- Integration Tests (Skipped if Docker daemon unreachable) ---

func TestRunJob_Success(t *testing.T) {
	cli, err := NewDockerClient()
	if err != nil {
		t.Skip("docker not available")
	}
	if _, err := cli.Ping(context.Background()); err != nil {
		t.Skip("docker daemon unreachable")
	}

	r, err := New(&mockStore{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	job := &drevtypes.Job{
		Name:  "test-success",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{
			{Name: "step1", Run: "echo hello drev"},
		},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err = r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Errorf("RunJob() error = %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "hello drev") {
		t.Errorf("RunJob() output = %q, want to contain 'hello drev'", out)
	}
}

func TestRunJob_Failure(t *testing.T) {
	cli, err := NewDockerClient()
	if err != nil {
		t.Skip("docker not available")
	}
	if _, err := cli.Ping(context.Background()); err != nil {
		t.Skip("docker daemon unreachable")
	}

	r, err := New(&mockStore{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	job := &drevtypes.Job{
		Name:  "test-fail",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{
			{Name: "fail", Run: "exit 1"},
		},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err = r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err == nil {
		t.Fatalf("RunJob() expected error, got nil")
	}
	if !strings.Contains(err.Error(), "exit code 1") {
		t.Errorf("RunJob() error = %v, want to contain 'exit code 1'", err)
	}
}

func TestRunJob_MultiStep(t *testing.T) {
	cli, err := NewDockerClient()
	if err != nil {
		t.Skip("docker not available")
	}
	if _, err := cli.Ping(context.Background()); err != nil {
		t.Skip("docker daemon unreachable")
	}

	r, err := New(&mockStore{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	job := &drevtypes.Job{
		Name:  "test-multi",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{
			{Name: "s1", Run: "echo step1"},
			{Name: "s2", Run: "echo step2"},
			{Name: "s3", Run: "echo step3"},
		},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err = r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Errorf("RunJob() error = %v", err)
	}

	out := buf.String()
	i1 := strings.Index(out, "step1")
	i2 := strings.Index(out, "step2")
	i3 := strings.Index(out, "step3")
	if i1 == -1 || i2 == -1 || i3 == -1 {
		t.Errorf("RunJob() output missing steps: %q", out)
	}
	if !(i1 < i2 && i2 < i3) {
		t.Errorf("RunJob() output steps out of order: %q", out)
	}
}

func TestRunJob_EnvVars(t *testing.T) {
	cli, err := NewDockerClient()
	if err != nil {
		t.Skip("docker not available")
	}
	if _, err := cli.Ping(context.Background()); err != nil {
		t.Skip("docker daemon unreachable")
	}

	r, err := New(&mockStore{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	job := &drevtypes.Job{
		Name:  "test-env",
		Image: "alpine:latest",
		Env: map[string]string{
			"DREV_TEST_VAR": "hello123",
		},
		Steps: []drevtypes.Step{
			{Name: "env", Run: "echo $DREV_TEST_VAR"},
		},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err = r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Errorf("RunJob() error = %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "hello123") {
		t.Errorf("RunJob() output = %q, want to contain 'hello123'", out)
	}
}

// --- DOCK-01 Resource Constraints Tests ---

func TestResourceLimits_DefaultValues(t *testing.T) {
	defaults := DefaultResourceLimits()

	if defaults.NanoCPUs != 2*1e9 {
		t.Errorf("expected default NanoCPUs 2*1e9 (2.0 CPUs), got %d", defaults.NanoCPUs)
	}
	if defaults.Memory != 2*1024*1024*1024 {
		t.Errorf("expected default Memory 2GB (%d bytes), got %d", 2*1024*1024*1024, defaults.Memory)
	}
	if defaults.MemorySwap != defaults.Memory {
		t.Errorf("expected default MemorySwap equal to Memory (swap disabled), got %d vs %d", defaults.MemorySwap, defaults.Memory)
	}
	if defaults.PidsLimit != 512 {
		t.Errorf("expected default PidsLimit 512, got %d", defaults.PidsLimit)
	}
	if err := defaults.Validate(); err != nil {
		t.Errorf("expected default limits to be valid, got: %v", err)
	}
}

func TestResourceLimits_AppliedToContainerCreate(t *testing.T) {
	var capturedHostConfig *container.HostConfig

	mock := &mockDockerClient{
		inspectFunc: func(ctx context.Context, image string) (types.ImageInspect, []byte, error) {
			return types.ImageInspect{ID: "mock-image"}, nil, nil
		},
		containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
			capturedHostConfig = hostConfig
			return container.CreateResponse{ID: "test-container-res"}, nil
		},
	}

	customLimits := ResourceLimits{
		NanoCPUs:   1500000000,         // 1.5 CPUs
		Memory:     1024 * 1024 * 1024, // 1 GB
		MemorySwap: 1024 * 1024 * 1024, // 1 GB (0 additional swap)
		PidsLimit:  256,
	}

	r := NewWithLimits(mock, &mockStore{}, customLimits)

	job := &drevtypes.Job{
		Name:  "test-res-apply",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{{Name: "step1", Run: "echo ok"}},
	}

	w, _ := workspace.Create()
	defer w.Cleanup()

	var buf bytes.Buffer
	err := r.RunJob(context.Background(), &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Fatalf("RunJob error: %v", err)
	}

	if capturedHostConfig == nil {
		t.Fatal("expected ContainerCreate to be called with hostConfig, but was nil")
	}

	res := capturedHostConfig.Resources
	if res.NanoCPUs != 1500000000 {
		t.Errorf("expected NanoCPUs 1500000000, got %d", res.NanoCPUs)
	}
	if res.Memory != 1024*1024*1024 {
		t.Errorf("expected Memory 1073741824, got %d", res.Memory)
	}
	if res.MemorySwap != 1024*1024*1024 {
		t.Errorf("expected MemorySwap 1073741824, got %d", res.MemorySwap)
	}
	if res.PidsLimit == nil || *res.PidsLimit != 256 {
		t.Errorf("expected PidsLimit 256, got %v", res.PidsLimit)
	}

	logOut := buf.String()
	if !strings.Contains(logOut, "[drev] enforcing container limits: 1.5 CPUs, 1024MB RAM, 0MB (disabled) swap, 256 PIDs") {
		t.Errorf("expected limit enforcement log line, got: %s", logOut)
	}
}

func TestResourceLimits_Validation(t *testing.T) {
	tests := []struct {
		name    string
		limits  ResourceLimits
		wantErr bool
	}{
		{
			name:    "valid defaults",
			limits:  DefaultResourceLimits(),
			wantErr: false,
		},
		{
			name: "invalid zero CPU",
			limits: ResourceLimits{
				NanoCPUs:   0,
				Memory:     1024 * 1024 * 1024,
				MemorySwap: 1024 * 1024 * 1024,
				PidsLimit:  512,
			},
			wantErr: true,
		},
		{
			name: "invalid negative CPU",
			limits: ResourceLimits{
				NanoCPUs:   -100,
				Memory:     1024 * 1024 * 1024,
				MemorySwap: 1024 * 1024 * 1024,
				PidsLimit:  512,
			},
			wantErr: true,
		},
		{
			name: "invalid memory below 64MB",
			limits: ResourceLimits{
				NanoCPUs:   1e9,
				Memory:     32 * 1024 * 1024, // 32MB
				MemorySwap: 32 * 1024 * 1024,
				PidsLimit:  512,
			},
			wantErr: true,
		},
		{
			name: "invalid memory swap less than memory",
			limits: ResourceLimits{
				NanoCPUs:   1e9,
				Memory:     1024 * 1024 * 1024, // 1GB
				MemorySwap: 512 * 1024 * 1024,  // 512MB < 1GB
				PidsLimit:  512,
			},
			wantErr: true,
		},
		{
			name: "valid unlimited swap",
			limits: ResourceLimits{
				NanoCPUs:   1e9,
				Memory:     1024 * 1024 * 1024,
				MemorySwap: -1, // unlimited swap allowed
				PidsLimit:  512,
			},
			wantErr: false,
		},
		{
			name: "valid additional swap",
			limits: ResourceLimits{
				NanoCPUs:   1e9,
				Memory:     1024 * 1024 * 1024,
				MemorySwap: 2048 * 1024 * 1024, // 1GB ram + 1GB swap
				PidsLimit:  512,
			},
			wantErr: false,
		},
		{
			name: "invalid zero PIDs",
			limits: ResourceLimits{
				NanoCPUs:   1e9,
				Memory:     1024 * 1024 * 1024,
				MemorySwap: 1024 * 1024 * 1024,
				PidsLimit:  0,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.limits.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestResourceLimits_LoadFromEnv(t *testing.T) {
	t.Setenv("DREV_JOB_CPU_LIMIT", "3.5")
	t.Setenv("DREV_JOB_MEMORY_LIMIT", "4GB")
	t.Setenv("DREV_JOB_SWAP_LIMIT", "2GB")
	t.Setenv("DREV_JOB_PIDS_LIMIT", "1024")

	limits, err := LoadResourceLimitsFromEnv()
	if err != nil {
		t.Fatalf("LoadResourceLimitsFromEnv error: %v", err)
	}

	if limits.NanoCPUs != int64(3.5*1e9) {
		t.Errorf("expected NanoCPUs %d, got %d", int64(3.5*1e9), limits.NanoCPUs)
	}
	if limits.Memory != 4*1024*1024*1024 {
		t.Errorf("expected Memory 4GB (%d), got %d", 4*1024*1024*1024, limits.Memory)
	}
	// MemorySwap = Memory + 2GB = 6GB
	if limits.MemorySwap != 6*1024*1024*1024 {
		t.Errorf("expected MemorySwap 6GB (%d), got %d", 6*1024*1024*1024, limits.MemorySwap)
	}
	if limits.PidsLimit != 1024 {
		t.Errorf("expected PidsLimit 1024, got %d", limits.PidsLimit)
	}
}

func TestResourceLimits_SwapSemantics(t *testing.T) {
	t.Run("explicit zero swap", func(t *testing.T) {
		t.Setenv("DREV_JOB_MEMORY_LIMIT", "1GB")
		t.Setenv("DREV_JOB_SWAP_LIMIT", "0")
		limits, err := LoadResourceLimitsFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if limits.MemorySwap != limits.Memory {
			t.Errorf("expected MemorySwap == Memory for swap=0, got %d vs %d", limits.MemorySwap, limits.Memory)
		}
	})

	t.Run("explicit unlimited swap", func(t *testing.T) {
		t.Setenv("DREV_JOB_MEMORY_LIMIT", "1GB")
		t.Setenv("DREV_JOB_SWAP_LIMIT", "-1")
		limits, err := LoadResourceLimitsFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if limits.MemorySwap != -1 {
			t.Errorf("expected MemorySwap == -1 for swap=-1, got %d", limits.MemorySwap)
		}
	})

	t.Run("invalid cpu env", func(t *testing.T) {
		t.Setenv("DREV_JOB_CPU_LIMIT", "not-a-number")
		_, err := LoadResourceLimitsFromEnv()
		if err == nil {
			t.Error("expected error for invalid CPU limit string, got nil")
		}
	})

	t.Run("invalid memory env", func(t *testing.T) {
		t.Setenv("DREV_JOB_MEMORY_LIMIT", "invalid-size")
		_, err := LoadResourceLimitsFromEnv()
		if err == nil {
			t.Error("expected error for invalid memory limit string, got nil")
		}
	})
}

func TestRunJob_ContextTimeout_CleansUpContainer(t *testing.T) {
	removedContainerID := ""
	var removeOpts container.RemoveOptions
	var removeCtxHasDeadline bool
	var removeCtxRemaining time.Duration

	pr, pw := io.Pipe()

	mock := &mockDockerClient{
		containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
			return container.CreateResponse{ID: "timeout-container-456"}, nil
		},
		containerLogsFn: func(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error) {
			return pr, nil
		},
		containerWaitFn: func(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error) {
			statusCh := make(chan container.WaitResponse)
			errCh := make(chan error)
			return statusCh, errCh
		},
		containerRemoveFn: func(ctx context.Context, containerID string, options container.RemoveOptions) error {
			removedContainerID = containerID
			removeOpts = options
			if d, ok := ctx.Deadline(); ok {
				removeCtxHasDeadline = true
				removeCtxRemaining = time.Until(d)
			}
			return nil
		},
	}
	defer pw.Close()

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "hung-job",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{{Name: "sleep", Run: "sleep 100"}},
	}

	w, err := workspace.Create()
	if err != nil {
		t.Fatalf("creating workspace: %v", err)
	}
	defer w.Cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	var buf bytes.Buffer
	err = r.RunJob(ctx, &drevtypes.Run{}, job, w, &buf)
	if err == nil {
		t.Fatal("expected error due to timeout, got nil")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded, got: %v", err)
	}

	if removedContainerID != "timeout-container-456" {
		t.Errorf("expected container %q to be removed, got %q", "timeout-container-456", removedContainerID)
	}
	if !removeOpts.Force {
		t.Errorf("expected Force: true in container remove options")
	}
	if !removeCtxHasDeadline {
		t.Error("expected container removal to use bounded cleanup context with deadline")
	}
	if removeCtxRemaining <= 0 || removeCtxRemaining > 16*time.Second {
		t.Errorf("expected cleanup context timeout of ~15s, got remaining %v", removeCtxRemaining)
	}
}

func TestRunJob_ContainerRemoveErrorDoesNotMaskOriginalError(t *testing.T) {
	pr, pw := io.Pipe()
	mock := &mockDockerClient{
		containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
			return container.CreateResponse{ID: "err-container-1"}, nil
		},
		containerLogsFn: func(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error) {
			return pr, nil
		},
		containerWaitFn: func(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error) {
			statusCh := make(chan container.WaitResponse)
			errCh := make(chan error)
			return statusCh, errCh
		},
		containerRemoveFn: func(ctx context.Context, containerID string, options container.RemoveOptions) error {
			return errors.New("daemon cleanup failure")
		},
	}
	defer pw.Close()

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "test-job",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{{Name: "step", Run: "sleep 10"}},
	}

	w, err := workspace.Create()
	if err != nil {
		t.Fatalf("creating workspace: %v", err)
	}
	defer w.Cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	var buf bytes.Buffer
	err = r.RunJob(ctx, &drevtypes.Run{}, job, w, &buf)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected original context.DeadlineExceeded to be preserved despite cleanup error, got: %v", err)
	}
}

func TestRunJob_CompletesBeforeTimeout(t *testing.T) {
	mock := &mockDockerClient{
		containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
			return container.CreateResponse{ID: "fast-container-789"}, nil
		},
	}

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:    "fast-job",
		Image:   "alpine:latest",
		Timeout: "5s",
		Steps:   []drevtypes.Step{{Name: "echo", Run: "echo quick"}},
	}

	w, err := workspace.Create()
	if err != nil {
		t.Fatalf("creating workspace: %v", err)
	}
	defer w.Cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var buf bytes.Buffer
	err = r.RunJob(ctx, &drevtypes.Run{}, job, w, &buf)
	if err != nil {
		t.Fatalf("expected job to succeed before timeout, got: %v", err)
	}
}

type closeTrackedReadCloser struct {
	io.ReadCloser
	closed atomic.Bool
}

func (c *closeTrackedReadCloser) Close() error {
	c.closed.Store(true)
	return c.ReadCloser.Close()
}

func TestRunJob_ContextCanceled_DuringLogStreaming_CleansUpContainer(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	defer pr.Close()

	trackedReader := &closeTrackedReadCloser{ReadCloser: pr}
	logsStarted := make(chan struct{})

	var removeCalled atomic.Bool
	var removedContainerID string
	var removeOpts container.RemoveOptions
	var removeCtxHasDeadline bool
	var removeCtxRemaining time.Duration

	mock := &mockDockerClient{
		containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
			return container.CreateResponse{ID: "cancel-stream-container"}, nil
		},
		containerLogsFn: func(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error) {
			close(logsStarted)
			return trackedReader, nil
		},
		containerWaitFn: func(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error) {
			return make(chan container.WaitResponse), make(chan error)
		},
		containerRemoveFn: func(ctx context.Context, containerID string, options container.RemoveOptions) error {
			removeCalled.Store(true)
			removedContainerID = containerID
			removeOpts = options
			if d, ok := ctx.Deadline(); ok {
				removeCtxHasDeadline = true
				removeCtxRemaining = time.Until(d)
			}
			return nil
		},
	}

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "stream-cancel-job",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{{Name: "stream", Run: "sleep 60"}},
	}

	w, err := workspace.Create()
	if err != nil {
		t.Fatalf("creating workspace: %v", err)
	}
	defer w.Cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		<-logsStarted
		cancel()
	}()

	var buf bytes.Buffer
	err = r.RunJob(ctx, &drevtypes.Run{ID: "run-cancel-stream"}, job, w, &buf)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

	if !trackedReader.closed.Load() {
		t.Error("expected logsReader.Close() to be called on context cancellation")
	}
	if !removeCalled.Load() {
		t.Fatal("expected ContainerRemove to be called on cancellation")
	}
	if removedContainerID != "cancel-stream-container" {
		t.Errorf("removed container = %q, want %q", removedContainerID, "cancel-stream-container")
	}
	if !removeOpts.Force {
		t.Error("expected Force: true in ContainerRemove options")
	}
	if !removeCtxHasDeadline || removeCtxRemaining <= 0 || removeCtxRemaining > 16*time.Second {
		t.Errorf("expected ~15s cleanup deadline, got hasDeadline=%v remaining=%v", removeCtxHasDeadline, removeCtxRemaining)
	}
}

func TestRunJob_ContextCanceled_DuringContainerWait_CleansUpContainer(t *testing.T) {
	waitStarted := make(chan struct{})

	var removeCalled atomic.Bool
	var removedContainerID string
	var removeOpts container.RemoveOptions
	var removeCtxHasDeadline bool
	var removeCtxRemaining time.Duration

	mock := &mockDockerClient{
		containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
			return container.CreateResponse{ID: "cancel-wait-container"}, nil
		},
		containerLogsFn: func(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error) {
			// Return EOF immediately so RunJob advances to ContainerWait
			return io.NopCloser(strings.NewReader("")), nil
		},
		containerWaitFn: func(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error) {
			close(waitStarted)
			return make(chan container.WaitResponse), make(chan error)
		},
		containerRemoveFn: func(ctx context.Context, containerID string, options container.RemoveOptions) error {
			removeCalled.Store(true)
			removedContainerID = containerID
			removeOpts = options
			if d, ok := ctx.Deadline(); ok {
				removeCtxHasDeadline = true
				removeCtxRemaining = time.Until(d)
			}
			return nil
		},
	}

	r := NewWithClient(mock, &mockStore{})
	job := &drevtypes.Job{
		Name:  "wait-cancel-job",
		Image: "alpine:latest",
		Steps: []drevtypes.Step{{Name: "wait", Run: "sleep 60"}},
	}

	w, err := workspace.Create()
	if err != nil {
		t.Fatalf("creating workspace: %v", err)
	}
	defer w.Cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		<-waitStarted
		cancel()
	}()

	var buf bytes.Buffer
	err = r.RunJob(ctx, &drevtypes.Run{ID: "run-cancel-wait"}, job, w, &buf)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

	if !removeCalled.Load() {
		t.Fatal("expected ContainerRemove to be called on ContainerWait cancellation")
	}
	if removedContainerID != "cancel-wait-container" {
		t.Errorf("removed container = %q, want %q", removedContainerID, "cancel-wait-container")
	}
	if !removeOpts.Force {
		t.Error("expected Force: true in ContainerRemove options")
	}
	if !removeCtxHasDeadline || removeCtxRemaining <= 0 || removeCtxRemaining > 16*time.Second {
		t.Errorf("expected ~15s cleanup deadline, got hasDeadline=%v remaining=%v", removeCtxHasDeadline, removeCtxRemaining)
	}
}

func TestRunJob_ContextCanceled_CleanupErrorLoggedAndDoesNotMask(t *testing.T) {
	cases := []struct {
		name        string
		removeErr   error
		wantWarning bool
	}{
		{
			name:        "non-NotFound error logs warning without masking",
			removeErr:   errors.New("daemon cleanup failure"),
			wantWarning: true,
		},
		{
			name:        "NotFound error is ignored without warning",
			removeErr:   errdefs.NotFound(errors.New("no such container")),
			wantWarning: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pr, pw := io.Pipe()
			defer pw.Close()
			defer pr.Close()

			logsStarted := make(chan struct{})
			mock := &mockDockerClient{
				containerCreateFn: func(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error) {
					return container.CreateResponse{ID: "cleanup-err-container-12345"}, nil
				},
				containerLogsFn: func(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error) {
					close(logsStarted)
					return pr, nil
				},
				containerRemoveFn: func(ctx context.Context, containerID string, options container.RemoveOptions) error {
					return tc.removeErr
				},
			}

			r := NewWithClient(mock, &mockStore{})
			job := &drevtypes.Job{
				Name:  "cleanup-warn-job",
				Image: "alpine:latest",
				Steps: []drevtypes.Step{{Name: "step", Run: "sleep 10"}},
			}

			w, err := workspace.Create()
			if err != nil {
				t.Fatalf("creating workspace: %v", err)
			}
			defer w.Cleanup()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			go func() {
				<-logsStarted
				cancel()
			}()

			var buf bytes.Buffer
			err = r.RunJob(ctx, &drevtypes.Run{ID: "run-cleanup-warn"}, job, w, &buf)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected original context.Canceled to be preserved, got: %v", err)
			}

			logOut := buf.String()
			hasWarning := strings.Contains(logOut, "[drev] warning: failed to remove container")
			if tc.wantWarning && !hasWarning {
				t.Errorf("expected warning in log output, got: %s", logOut)
			}
			if tc.wantWarning && !strings.Contains(logOut, "daemon cleanup failure") {
				t.Errorf("expected underlying remove error in log output, got: %s", logOut)
			}
			if !tc.wantWarning && hasWarning {
				t.Errorf("did not expect warning for NotFound error, got: %s", logOut)
			}
		})
	}
}
