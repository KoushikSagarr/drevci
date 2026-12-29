package parser

import (
	"errors"
	"os"
	"strings"
	"testing"
)

func TestValidPipeline(t *testing.T) {
	yml := `
name: my-pipeline
triggers:
  - push
env:
  GO_ENV: test
jobs:
  - name: lint
    image: golangci/golangci-lint:latest
    steps:
      - name: run linter
        run: golangci-lint run ./...
  - name: test
    image: golang:1.22-alpine
    depends_on:
      - lint
    steps:
      - name: run tests
        run: go test ./...
`
	p, err := ParseBytes([]byte(yml))
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if p.Name != "my-pipeline" {
		t.Errorf("expected name %q, got %q", "my-pipeline", p.Name)
	}
	if len(p.Jobs) != 2 {
		t.Errorf("expected 2 jobs, got %d", len(p.Jobs))
	}
	if p.Env["GO_ENV"] != "test" {
		t.Errorf("expected env GO_ENV=test, got %q", p.Env["GO_ENV"])
	}
	if len(p.Jobs[1].DependsOn) != 1 || p.Jobs[1].DependsOn[0] != "lint" {
		t.Errorf("expected job 'test' to depend on 'lint'")
	}
}

func TestMissingPipelineName(t *testing.T) {
	yml := `
jobs:
  - name: build
    image: golang:1.22-alpine
    steps:
      - name: compile
        run: go build ./...
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for missing pipeline name")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ParseError, got %T: %v", err, err)
	}
	if pe.Field != "name" {
		t.Errorf("expected field %q, got %q", "name", pe.Field)
	}
}

func TestJobWithNoSteps(t *testing.T) {
	yml := `
name: bad-pipeline
jobs:
  - name: empty-job
    image: alpine:latest
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for job with no steps")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ParseError, got %T: %v", err, err)
	}
	if !strings.Contains(pe.Message, "at least one step") {
		t.Errorf("expected message about missing steps, got: %s", pe.Message)
	}
}

func TestCircularDependency(t *testing.T) {
	yml := `
name: circular
jobs:
  - name: a
    image: alpine
    depends_on:
      - b
    steps:
      - name: step-a
        run: echo a
  - name: b
    image: alpine
    depends_on:
      - a
    steps:
      - name: step-b
        run: echo b
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for circular dependency")
	}
	msg := err.Error()
	if !strings.Contains(msg, "circular dependency detected") {
		t.Errorf("expected circular dependency error, got: %s", msg)
	}
	if !strings.Contains(msg, "a") || !strings.Contains(msg, "b") {
		t.Errorf("expected cycle to mention both jobs, got: %s", msg)
	}
}

func TestUnknownDependsOn(t *testing.T) {
	yml := `
name: bad-dep
jobs:
  - name: build
    image: golang:1.22-alpine
    depends_on:
      - nonexistent
    steps:
      - name: compile
        run: go build ./...
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for unknown depends_on reference")
	}
	msg := err.Error()
	if !strings.Contains(msg, "unknown job") {
		t.Errorf("expected unknown job error, got: %s", msg)
	}
	if !strings.Contains(msg, "nonexistent") {
		t.Errorf("expected error to mention %q, got: %s", "nonexistent", msg)
	}
}

func TestDuplicateJobNames(t *testing.T) {
	yml := `
name: dup
jobs:
  - name: build
    image: alpine
    steps:
      - name: s1
        run: echo 1
  - name: build
    image: alpine
    steps:
      - name: s2
        run: echo 2
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for duplicate job names")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ParseError, got %T: %v", err, err)
	}
	if !strings.Contains(pe.Message, "duplicate") {
		t.Errorf("expected duplicate error, got: %s", pe.Message)
	}
}

func TestParseBytesWithExampleConfig(t *testing.T) {
	data, err := os.ReadFile("../../configs/example.drev.yml")
	if err != nil {
		t.Fatalf("reading example config: %v", err)
	}
	p, err := ParseBytes(data)
	if err != nil {
		t.Fatalf("expected no error parsing example config, got: %v", err)
	}
	if p.Name != "drev-ci-pipeline" {
		t.Errorf("expected name %q, got %q", "drev-ci-pipeline", p.Name)
	}
	if len(p.Jobs) != 2 {
		t.Fatalf("expected 2 jobs, got %d", len(p.Jobs))
	}
	if p.Jobs[0].Name != "test" {
		t.Errorf("expected first job %q, got %q", "test", p.Jobs[0].Name)
	}
	if p.Jobs[1].Name != "build" {
		t.Errorf("expected second job %q, got %q", "build", p.Jobs[1].Name)
	}
	if len(p.Jobs[1].DependsOn) != 1 || p.Jobs[1].DependsOn[0] != "test" {
		t.Error("expected build job to depend on test")
	}
	if p.Env["APP_NAME"] != "drev" {
		t.Errorf("expected APP_NAME=drev, got %q", p.Env["APP_NAME"])
	}
}

func TestValidJobTimeout(t *testing.T) {
	yml := `
name: timeout-pipeline
jobs:
  - name: quick-job
    image: alpine:latest
    timeout: 30s
    steps:
      - name: step1
        run: echo hi
  - name: long-job
    image: alpine:latest
    timeout: 5m
    steps:
      - name: step2
        run: echo bye
`
	p, err := ParseBytes([]byte(yml))
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if p.Jobs[0].Timeout != "30s" {
		t.Errorf("expected timeout '30s', got %q", p.Jobs[0].Timeout)
	}
	if p.Jobs[1].Timeout != "5m" {
		t.Errorf("expected timeout '5m', got %q", p.Jobs[1].Timeout)
	}
}

func TestInvalidJobTimeoutFormat(t *testing.T) {
	yml := `
name: bad-timeout
jobs:
  - name: job1
    image: alpine:latest
    timeout: not-a-duration
    steps:
      - name: step1
        run: echo hi
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for invalid timeout format")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ParseError, got %T: %v", err, err)
	}
	if pe.Field != "jobs[0].timeout" {
		t.Errorf("expected field 'jobs[0].timeout', got %q", pe.Field)
	}
	if !strings.Contains(pe.Message, "invalid timeout") {
		t.Errorf("expected invalid timeout message, got: %s", pe.Message)
	}
}

func TestJobTimeoutZero(t *testing.T) {
	yml := `
name: zero-timeout
jobs:
  - name: job1
    image: alpine:latest
    timeout: 0s
    steps:
      - name: step1
        run: echo hi
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for zero timeout")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ParseError, got %T: %v", err, err)
	}
	if pe.Field != "jobs[0].timeout" {
		t.Errorf("expected field 'jobs[0].timeout', got %q", pe.Field)
	}
	if !strings.Contains(pe.Message, "greater than zero") {
		t.Errorf("expected greater than zero message, got: %s", pe.Message)
	}
}

func TestJobTimeoutNegative(t *testing.T) {
	yml := `
name: negative-timeout
jobs:
  - name: job1
    image: alpine:latest
    timeout: -5s
    steps:
      - name: step1
        run: echo hi
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for negative timeout")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ParseError, got %T: %v", err, err)
	}
	if pe.Field != "jobs[0].timeout" {
		t.Errorf("expected field 'jobs[0].timeout', got %q", pe.Field)
	}
	if !strings.Contains(pe.Message, "greater than zero") {
		t.Errorf("expected greater than zero message, got: %s", pe.Message)
	}
}

func TestJobWithoutTimeout(t *testing.T) {
	yml := `
name: no-timeout
jobs:
  - name: job1
    image: alpine:latest
    steps:
      - name: step1
        run: echo hi
`
	p, err := ParseBytes([]byte(yml))
	if err != nil {
		t.Fatalf("expected no error for job without timeout, got: %v", err)
	}
	if p.Jobs[0].Timeout != "" {
		t.Errorf("expected empty timeout, got %q", p.Jobs[0].Timeout)
	}
}

func TestStrictYAML_UnknownTopLevelField(t *testing.T) {
	yml := `name: strict-top
unknown_top: true
jobs:
  - name: build
    image: alpine:latest
    steps:
      - name: s1
        run: echo ok
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for unknown top-level field, got nil")
	}
	msg := err.Error()
	if !strings.Contains(msg, "line 2") || !strings.Contains(msg, "unknown_top") || !strings.Contains(msg, "Pipeline") {
		t.Errorf("expected line number, field name, and type context in error, got: %v", err)
	}
}

func TestStrictYAML_UnknownJobField(t *testing.T) {
	yml := `name: strict-job
jobs:
  - name: build
    image: alpine:latest
    depends:
      - other
    steps:
      - name: s1
        run: echo ok
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for unknown job-level field, got nil")
	}
	msg := err.Error()
	if !strings.Contains(msg, "line 5") || !strings.Contains(msg, "depends") || !strings.Contains(msg, "Job") {
		t.Errorf("expected line number, field name, and Job type context in error, got: %v", err)
	}
}

func TestStrictYAML_UnknownStepField(t *testing.T) {
	yml := `name: strict-step
jobs:
  - name: build
    image: alpine:latest
    steps:
      - name: s1
        command: echo ok
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for unknown step-level field, got nil")
	}
	msg := err.Error()
	if !strings.Contains(msg, "line 7") || !strings.Contains(msg, "command") || !strings.Contains(msg, "Step") {
		t.Errorf("expected line number, field name, and Step type context in error, got: %v", err)
	}
}

func TestStrictYAML_MultipleDocumentsRejected(t *testing.T) {
	yml := `name: doc1
jobs:
  - name: build
    image: alpine:latest
    steps:
      - name: s1
        run: echo one
---
name: doc2
jobs:
  - name: test
    image: alpine:latest
    steps:
      - name: s2
        run: echo two
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for multiple YAML documents, got nil")
	}
	if !strings.Contains(err.Error(), "multiple YAML documents") {
		t.Errorf("expected multiple YAML documents error, got: %v", err)
	}
}

func TestStrictYAML_TrailingMalformedDocumentRejected(t *testing.T) {
	yml := `name: doc1
jobs:
  - name: build
    image: alpine:latest
    steps:
      - name: s1
        run: echo one
---
[unclosed
`
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected error for trailing malformed YAML document, got nil")
	}
	if !strings.Contains(err.Error(), "parsing YAML") {
		t.Errorf("expected parsing YAML error, got: %v", err)
	}
}

func TestStrictYAML_EmptyAndCommentOnlyReachValidation(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "whitespace", input: "   \n  \n"},
		{name: "comment-only", input: "# just a comment\n# another comment\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseBytes([]byte(tc.input))
			if err == nil {
				t.Fatal("expected validation error, got nil")
			}
			var pe *ParseError
			if !errors.As(err, &pe) {
				t.Fatalf("expected *ParseError (missing name), got %T: %v", err, err)
			}
			if pe.Field != "name" {
				t.Errorf("expected Field 'name', got %q", pe.Field)
			}
		})
	}
}

func TestStrictYAML_InvalidSyntax(t *testing.T) {
	yml := "name: broken\njobs:\n  - name: [unclosed\n"
	_, err := ParseBytes([]byte(yml))
	if err == nil {
		t.Fatal("expected syntax error, got nil")
	}
	if !strings.Contains(err.Error(), "parsing YAML") || !strings.Contains(err.Error(), "line ") {
		t.Errorf("expected parsing YAML error with line context, got: %v", err)
	}
}

func TestParseFile_ExistingConfigFixtures(t *testing.T) {
	fixtures := []string{
		"../../configs/drev-ci.yml",
		"../../configs/drev-ci-failing.yml",
		"../../configs/example.drev.yml",
	}
	for _, path := range fixtures {
		t.Run(path, func(t *testing.T) {
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("fixture %s missing: %v", path, err)
			}
			p, err := ParseFile(path)
			if err != nil {
				t.Fatalf("expected fixture %s to parse cleanly, got: %v", path, err)
			}
			if p.Name == "" || len(p.Jobs) == 0 {
				t.Errorf("unexpected empty pipeline from %s: %+v", path, p)
			}
		})
	}
}

func TestParseBytes_JobSecretsValidation(t *testing.T) {
	valid := `
name: secrets-valid
jobs:
  - name: build
    image: alpine
    secrets:
      - API_TOKEN
      - _DB_PASS_2
    steps:
      - name: ok
        run: echo ok
`
	if _, err := ParseBytes([]byte(valid)); err != nil {
		t.Fatalf("expected valid secrets YAML to pass, got %v", err)
	}

	invalidName := `
name: secrets-invalid
jobs:
  - name: build
    image: alpine
    secrets:
      - BAD-NAME
    steps:
      - name: ok
        run: echo ok
`
	if _, err := ParseBytes([]byte(invalidName)); err == nil {
		t.Fatal("expected error for invalid secret name")
	}

	dup := `
name: secrets-dup
jobs:
  - name: build
    image: alpine
    secrets:
      - API_TOKEN
      - API_TOKEN
    steps:
      - name: ok
        run: echo ok
`
	if _, err := ParseBytes([]byte(dup)); err == nil {
		t.Fatal("expected error for duplicate secret name")
	}
}
