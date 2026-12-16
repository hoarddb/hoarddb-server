package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// minSecretBytes is the shortest value the redactor protects: replacing a 3-byte password
// would shred unrelated output.
const minSecretBytes = 8

const redactedMark = "[REDACTED]"

// secretSet holds the credentials of one run so every sink can remove them from its text. The
// ring CLI holds two kinds: the login password (flag, config, environment) and the new password
// of a user statement. Document values are data and never go through it.
type secretSet struct {
	mu     sync.Mutex
	values map[string]struct{}
	// forms is every spelling of every value, longest first, rebuilt on Add.
	forms []string
}

func newSecretSet() *secretSet { return &secretSet{values: map[string]struct{}{}} }

// Add records a value to redact. It reports whether the value is long enough to be protected.
//
// A value with a newline is also added one line at a time, because output is redacted per line
// and no single line of it would match the whole value.
func (s *secretSet) Add(value string) bool {
	if s == nil {
		return false
	}
	if strings.ContainsAny(value, "\r\n") {
		for _, line := range strings.FieldsFunc(value, func(r rune) bool { return r == '\n' || r == '\r' }) {
			s.addOne(line)
		}
	}
	return s.addOne(value)
}

func (s *secretSet) addOne(value string) bool {
	if len(value) < minSecretBytes {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, known := s.values[value]; known {
		return true
	}
	s.values[value] = struct{}{}
	unique := map[string]struct{}{}
	for known := range s.values {
		for _, form := range secretForms(known) {
			unique[form] = struct{}{}
		}
	}
	s.forms = s.forms[:0]
	for form := range unique {
		s.forms = append(s.forms, form)
	}
	// Longest first, so a value that contains another is replaced whole.
	sort.Slice(s.forms, func(i, j int) bool { return len(s.forms[i]) > len(s.forms[j]) })
	return true
}

// secretForms are the spellings a value takes in output: raw, as json.Marshal writes it (with
// and without HTML escaping), as strconv.Quote writes it (what %q and slog's text handler use),
// and each of those escaped once more, which is a %q-formatted error logged through slog.
func secretForms(value string) []string {
	once := []string{value}
	if escaped, err := json.Marshal(value); err == nil {
		once = append(once, strings.Trim(string(escaped), `"`))
	}
	var plain bytes.Buffer
	encoder := json.NewEncoder(&plain)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err == nil {
		once = append(once, strings.Trim(strings.TrimSpace(plain.String()), `"`))
	}
	once = append(once, strings.Trim(strconv.Quote(value), `"`))
	forms := append([]string(nil), once...)
	for _, form := range once {
		forms = append(forms, strings.Trim(strconv.Quote(form), `"`))
		if escaped, err := json.Marshal(form); err == nil {
			forms = append(forms, strings.Trim(string(escaped), `"`))
		}
	}
	return forms
}

// AddCredential records a configured credential, or warns once on w when it is too short to be
// redacted without shredding unrelated output.
func (s *secretSet) AddCredential(w io.Writer, name, value string) {
	if s == nil || value == "" || s.Add(value) {
		return
	}
	_, _ = fmt.Fprintf(w, "warning: the %s is shorter than %d bytes, so it cannot be protected from appearing in output; use a longer one\n", name, minSecretBytes)
}

// Redact replaces every recorded value in text with [REDACTED].
func (s *secretSet) Redact(text string) string {
	if s == nil {
		return text
	}
	s.mu.Lock()
	forms := s.forms
	s.mu.Unlock()
	for _, form := range forms {
		if form != "" {
			text = strings.ReplaceAll(text, form, redactedMark)
		}
	}
	return text
}

// redactingWriter redacts per line: it holds back an unfinished line until its newline or
// Flush, so a value split across two Write calls is still caught.
type redactingWriter struct {
	mu      sync.Mutex
	dst     io.Writer
	set     *secretSet
	pending []byte
}

func newRedactingWriter(dst io.Writer, set *secretSet) *redactingWriter {
	return &redactingWriter{dst: dst, set: set}
}

// Write buffers p and emits every complete line, redacted.
func (w *redactingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending = append(w.pending, p...)
	for {
		end := bytes.IndexByte(w.pending, '\n')
		if end < 0 {
			return len(p), nil
		}
		line := string(w.pending[:end+1])
		w.pending = w.pending[end+1:]
		if _, err := io.WriteString(w.dst, w.set.Redact(line)); err != nil {
			return len(p), fmt.Errorf("write redacted line: %w", err)
		}
	}
}

// Flush writes the unfinished last line, redacted.
func (w *redactingWriter) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) == 0 {
		return nil
	}
	rest := string(w.pending)
	w.pending = nil
	if _, err := io.WriteString(w.dst, w.set.Redact(rest)); err != nil {
		return fmt.Errorf("flush redacted text: %w", err)
	}
	return nil
}

// oneShotLogHandler is the slog handler of a -c or -f run: warnings and errors (the level the
// interactive session uses, so an unpinned member certificate still shows), or everything with
// --debug. It writes through w, which is the redacting stderr, so a record cannot bypass it.
func oneShotLogHandler(w io.Writer, debug bool) slog.Handler {
	level := slog.LevelWarn
	if debug {
		level = slog.LevelDebug
	}
	return slog.NewTextHandler(w, &slog.HandlerOptions{Level: level})
}

// startOneShotRedaction puts the redactor between a run and its stderr and installs the run's slog
// handler behind it. The returned function writes the unfinished last line and restores the
// previous default logger, which tests share across a process.
func startOneShotRedaction(dst io.Writer, secrets *secretSet, debug bool) (io.Writer, func()) {
	writer := newRedactingWriter(dst, secrets)
	previous := slog.Default()
	slog.SetDefault(slog.New(oneShotLogHandler(writer, debug)))
	return writer, func() {
		_ = writer.Flush()
		slog.SetDefault(previous)
	}
}
