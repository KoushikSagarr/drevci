package secrets

import (
	"bytes"
	"errors"
	"io"
	"sort"
	"sync"
)

const (
	// MinSecretLength is the shortest secret value accepted by RedactingWriter.
	MinSecretLength = 4
)

var (
	// RedactedPlaceholder replaces every detected secret value in output streams.
	RedactedPlaceholder = []byte("[REDACTED]")

	// ErrSecretTooShort is returned when a secret value shorter than MinSecretLength is registered.
	ErrSecretTooShort = errors.New("secret value too short for redaction")
)

// RedactingWriter is a concurrency-safe io.Writer that replaces registered secret values
// with [REDACTED], including when secrets span multiple Write calls.
//
// All methods (Write, Flush, Close) are safe for concurrent use via an internal mutex.
// Once the underlying writer returns an error, the error is sticky and buffered bytes
// are discarded rather than emitted unredacted.
type RedactingWriter struct {
	mu      sync.Mutex
	dst     io.Writer
	secrets [][]byte // deduplicated, sorted longest-first
	maxLen  int
	buf     []byte
	err     error
	closed  bool
}

// NewRedactingWriter wraps dst and registers the given secret values for redaction.
// Secrets shorter than MinSecretLength bytes are rejected with ErrSecretTooShort.
func NewRedactingWriter(dst io.Writer, secretValues []string) (*RedactingWriter, error) {
	if dst == nil {
		return nil, errors.New("destination writer is required")
	}
	seen := make(map[string]struct{}, len(secretValues))
	var list [][]byte
	maxLen := 0
	for _, s := range secretValues {
		if s == "" {
			continue
		}
		if len(s) < MinSecretLength {
			return nil, ErrSecretTooShort
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		b := []byte(s)
		list = append(list, b)
		if len(b) > maxLen {
			maxLen = len(b)
		}
	}
	// Sort longest-first so overlapping secrets prefer the longest match.
	sort.Slice(list, func(i, j int) bool {
		if len(list[i]) != len(list[j]) {
			return len(list[i]) > len(list[j])
		}
		return bytes.Compare(list[i], list[j]) < 0
	})
	return &RedactingWriter{
		dst:     dst,
		secrets: list,
		maxLen:  maxLen,
	}, nil
}

// Write processes p, emitting redacted bytes to the underlying writer and holding back
// at most maxLen-1 trailing bytes that could form the prefix of a secret.
func (w *RedactingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.err != nil {
		return 0, w.err
	}
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	if len(w.secrets) == 0 {
		n, err := w.dst.Write(p)
		if err != nil {
			w.err = err
		}
		return n, err
	}

	w.buf = append(w.buf, p...)
	w.buf = w.replaceAll(w.buf)

	keep := w.longestPrefixSuffixLen(w.buf)
	emitLen := len(w.buf) - keep
	if emitLen > 0 {
		if err := w.writeAll(w.buf[:emitLen]); err != nil {
			w.buf = nil
			w.err = err
			return 0, err
		}
		// Shift retained tail to the front to avoid unbounded slice growth.
		remaining := copy(w.buf, w.buf[emitLen:])
		w.buf = w.buf[:remaining]
	}
	return len(p), nil
}

// Flush drains the internal buffer. Complete secrets are replaced with [REDACTED],
// and any trailing byte sequence that is a prefix of a registered secret is also
// replaced with [REDACTED] so partial secret fragments cannot leak.
func (w *RedactingWriter) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.err != nil {
		return w.err
	}
	return w.flushLocked()
}

// Close flushes remaining buffered bytes safely and marks the writer closed.
func (w *RedactingWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return w.err
	}
	w.closed = true
	if w.err != nil {
		w.buf = nil
		return w.err
	}
	return w.flushLocked()
}

func (w *RedactingWriter) flushLocked() error {
	if len(w.buf) == 0 {
		return nil
	}
	w.buf = w.replaceAll(w.buf)
	if keep := w.longestPrefixSuffixLen(w.buf); keep > 0 {
		out := append([]byte(nil), w.buf[:len(w.buf)-keep]...)
		out = append(out, RedactedPlaceholder...)
		w.buf = out
	}
	if err := w.writeAll(w.buf); err != nil {
		w.buf = nil
		w.err = err
		return err
	}
	w.buf = nil
	return nil
}

func (w *RedactingWriter) replaceAll(data []byte) []byte {
	out := data
	for _, s := range w.secrets {
		if bytes.Contains(out, s) {
			out = bytes.ReplaceAll(out, s, RedactedPlaceholder)
		}
	}
	return out
}

// longestPrefixSuffixLen returns the length of the longest suffix of data that is a
// proper prefix of any registered secret.
func (w *RedactingWriter) longestPrefixSuffixLen(data []byte) int {
	maxCheck := w.maxLen - 1
	if maxCheck <= 0 || len(data) == 0 {
		return 0
	}
	if maxCheck > len(data) {
		maxCheck = len(data)
	}
	for l := maxCheck; l >= 1; l-- {
		suffix := data[len(data)-l:]
		for _, s := range w.secrets {
			if len(s) > l && bytes.HasPrefix(s, suffix) {
				return l
			}
		}
	}
	return 0
}

func (w *RedactingWriter) writeAll(p []byte) error {
	for len(p) > 0 {
		n, err := w.dst.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
