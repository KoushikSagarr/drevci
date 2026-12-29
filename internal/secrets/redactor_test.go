package secrets

import (
	"bytes"
	"errors"
	"strings"
	"sync"
	"testing"
)

func TestRedactingWriter_ShortSecretRejected(t *testing.T) {
	var buf bytes.Buffer
	if _, err := NewRedactingWriter(&buf, []string{"abc"}); !errors.Is(err, ErrSecretTooShort) {
		t.Fatalf("expected ErrSecretTooShort, got %v", err)
	}
}

func TestRedactingWriter_ExactAndBoundaryAndOverlapping(t *testing.T) {
	secrets := []string{"tok_abcdef", "tok_abc", "pw1234"}

	cases := []struct {
		name   string
		chunks []string
		want   string
	}{
		{
			name:   "exact match in single write",
			chunks: []string{"value=tok_abcdef done"},
			want:   "value=[REDACTED] done",
		},
		{
			name:   "secret spanning two writes",
			chunks: []string{"prefix tok_ab", "cdef suffix"},
			want:   "prefix [REDACTED] suffix",
		},
		{
			name:   "secret spanning many single-byte writes",
			chunks: strings.Split("a=pw1234!", ""),
			want:   "a=[REDACTED]!",
		},
		{
			name:   "overlapping secrets prefer longest",
			chunks: []string{"x=tok_abcdef y=tok_abc z"},
			want:   "x=[REDACTED] y=[REDACTED] z",
		},
		{
			name:   "secret at beginning and end",
			chunks: []string{"pw1234 middle pw1234"},
			want:   "[REDACTED] middle [REDACTED]",
		},
		{
			name:   "partial secret fragment redacted on flush/close",
			chunks: []string{"start pw12"},
			want:   "start [REDACTED]",
		},
		{
			name:   "unrelated text preserved",
			chunks: []string{"hello world 12345"},
			want:   "hello world 12345",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var dst bytes.Buffer
			rw, err := NewRedactingWriter(&dst, secrets)
			if err != nil {
				t.Fatalf("NewRedactingWriter: %v", err)
			}
			for _, ch := range tc.chunks {
				if _, err := rw.Write([]byte(ch)); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			if err := rw.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if got := dst.String(); got != tc.want {
				t.Errorf("output = %q, want %q", got, tc.want)
			}
		})
	}
}

type failingWriter struct {
	err error
}

func (f failingWriter) Write([]byte) (int, error) {
	return 0, f.err
}

func TestRedactingWriter_ErrorIsStickyAndDropsBuffer(t *testing.T) {
	sentinel := errors.New("disk full")
	rw, err := NewRedactingWriter(failingWriter{err: sentinel}, []string{"secret_value"})
	if err != nil {
		t.Fatalf("NewRedactingWriter: %v", err)
	}
	if _, err := rw.Write([]byte("hello world")); !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	if err := rw.Flush(); !errors.Is(err, sentinel) {
		t.Fatalf("expected sticky sentinel error on Flush, got %v", err)
	}
	if err := rw.Close(); !errors.Is(err, sentinel) {
		t.Fatalf("expected sticky sentinel error on Close, got %v", err)
	}
}

func TestRedactingWriter_ConcurrentWrites(t *testing.T) {
	var dst bytes.Buffer
	rw, err := NewRedactingWriter(&dst, []string{"super_secret"})
	if err != nil {
		t.Fatalf("NewRedactingWriter: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = rw.Write([]byte("line super_secret ok\n"))
			}
		}()
	}
	wg.Wait()
	if err := rw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if strings.Contains(dst.String(), "super_secret") {
		t.Fatal("secret leaked in concurrent output")
	}
}
