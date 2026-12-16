package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
	"unicode/utf8"
)

// envelopeFormatVersion is format_version of every --json object. Fields are only ever added.
const envelopeFormatVersion = 1

// invocationOrigin is the origin of a failure that belongs to no statement: the run could not
// start (flags, connection, --db) and index is 0.
const invocationOrigin = "invocation"

// envelopeObject is one line of --json output: the outcome of one statement, or of the invocation.
type envelopeObject struct {
	FormatVersion int        `json:"format_version"`
	Index         int        `json:"index"`
	Origin        string     `json:"origin"`
	OK            bool       `json:"ok"`
	ElapsedMS     int64      `json:"elapsed_ms"`
	Result        any        `json:"result,omitempty"`
	Error         *errorBody `json:"error,omitempty"`
}

// errorBody is the error object of a failed envelope. Class is the exit class, so a script can
// branch on it the way it branches on the exit code; Code is the ring's own code name.
type errorBody struct {
	Class    string `json:"class"`
	Code     string `json:"code"`
	WireCode *int   `json:"wire_code,omitempty"`
	Message  string `json:"message"`
}

// envelopeError builds the error object from the failure itself. The class comes from the exit
// status the failure already carries and the code from RingError.Code; nothing is guessed from the
// message text, so a changed sentence cannot change what a script sees.
func envelopeError(err error) errorBody {
	var unsupported *JSONUnsupportedError
	if errors.As(err, &unsupported) {
		return errorBody{Class: "usage", Code: "JSON_UNSUPPORTED", Message: unsupported.Error()}
	}
	failed := ringFailure(err)
	class, _ := ExitClass(failed.Exit)
	if class == "" {
		// An exit that is no failure class (0 or 5) on a failed statement is a refusal.
		class = "refused"
	}
	body := errorBody{Class: class, Code: failed.Code, Message: failed.Message}
	if body.Code == "" {
		body.Code = codeForClass(class, failed.Err)
	}
	if wire, isRefusal := ringRefusalCodeOf(failed); isRefusal {
		number := int(wire)
		body.WireCode = &number
	}
	return body
}

// codeForClass names a failure that has no ring code: a local refusal, a dial failure, a lost
// connection.
func codeForClass(class string, cause error) string {
	switch class {
	case "usage":
		return "USAGE"
	case "partial":
		return "PARTIAL"
	case "interrupted":
		return "INTERRUPTED"
	case "connect":
		return "CONNECT_FAILED"
	case "auth":
		return "AUTH_FAILED"
	case "unavailable":
		var network net.Error
		if cause != nil && (ringFrameUnknown(cause) || errors.As(cause, &network)) {
			return "CONNECTION_LOST"
		}
		return "UNAVAILABLE"
	}
	return "REFUSED"
}

// envelopeTextCap is the most bytes of one string (message or origin) an object carries. A statement
// can echo into a message, and an object larger than the pipe's atomic write (PIPE_BUF, 4096 on
// Linux) can reach a reader in pieces, so the echoed text is cut with a visible ellipsis. Only the
// object is cut: the text on stderr is not.
const envelopeTextCap = 512

// envelopeEllipsis marks a cut string.
const envelopeEllipsis = "..."

// capText cuts text to envelopeTextCap bytes on a character boundary and marks the cut.
func capText(text string) string {
	if len(text) <= envelopeTextCap {
		return text
	}
	cut := envelopeTextCap - len(envelopeEllipsis)
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + envelopeEllipsis
}

// redactObject removes every protected value from the strings of obj. It runs before capText, so a
// value that straddles the cut is replaced whole and no prefix of it survives.
func redactObject(secrets *secretSet, obj envelopeObject) envelopeObject {
	obj.Origin = secrets.Redact(obj.Origin)
	obj.Result = redactResult(secrets, obj.Result)
	if obj.Error != nil {
		redacted := *obj.Error
		redacted.Code = secrets.Redact(redacted.Code)
		redacted.Message = secrets.Redact(redacted.Message)
		obj.Error = &redacted
	}
	return obj
}

// redactResult redacts every string of a result, whatever the result holds: a name or a message the
// server sent can equal a registered value. A string that equals one becomes [REDACTED], so the
// object stays valid and the value does not leave. Results are not capped: only message and origin are.
func redactResult(secrets *secretSet, value any) any {
	switch typed := value.(type) {
	case string:
		return secrets.Redact(typed)
	case map[string]any:
		redacted := make(map[string]any, len(typed))
		for key, member := range typed {
			redacted[secrets.Redact(key)] = redactResult(secrets, member)
		}
		return redacted
	case []any:
		redacted := make([]any, len(typed))
		for i, member := range typed {
			redacted[i] = redactResult(secrets, member)
		}
		return redacted
	case []map[string]any:
		redacted := make([]map[string]any, len(typed))
		for i, member := range typed {
			redacted[i] = redactResult(secrets, member).(map[string]any)
		}
		return redacted
	case []string:
		redacted := make([]string, len(typed))
		for i, member := range typed {
			redacted[i] = secrets.Redact(member)
		}
		return redacted
	}
	return value
}

// capObject applies capText to the strings of obj.
func capObject(obj envelopeObject) envelopeObject {
	obj.Origin = capText(obj.Origin)
	if obj.Error != nil {
		capped := *obj.Error
		capped.Message = capText(capped.Message)
		obj.Error = &capped
	}
	return obj
}

// redactLine removes every protected value from an encoded line, in the spellings the encoder gives
// it. It is the second layer: it also catches a value that only exists after encoding.
func redactLine(secrets *secretSet, line []byte) []byte {
	return []byte(secrets.Redact(string(line)))
}

// writeObject writes obj as one line in one Write call, so two objects never share a write and a
// reader that reads whole writes never sees half of one. Strings are redacted, then capped, then
// encoded, and the encoded line is redacted again. A line the redactor damaged is replaced by a
// fixed error object, so the output is always one valid object.
func writeObject(w io.Writer, secrets *secretSet, obj envelopeObject) error {
	obj = capObject(redactObject(secrets, obj))
	line, err := encodeObject(obj)
	if err != nil {
		return fmt.Errorf("encoding the --json object: %w", err)
	}
	line = redactLine(secrets, line)
	if !wellFormedObject(line) {
		withheld := envelopeObject{FormatVersion: envelopeFormatVersion, Index: obj.Index, Origin: obj.Origin, ElapsedMS: obj.ElapsedMS,
			Error: &errorBody{Class: "refused", Code: "OUTPUT_WITHHELD", Message: "the output held a protected value and was withheld"}}
		line, err = encodeObject(withheld)
		if err != nil {
			return fmt.Errorf("encoding the --json object: %w", err)
		}
	}
	if _, err := w.Write(line); err != nil {
		return fmt.Errorf("writing the --json object: %w", err)
	}
	return nil
}

// newInvocationError is the failure of something that is no statement. A zero exit would reach a
// script as success, so it is raised to a refusal.
func newInvocationError(message string, exit int) *RingError {
	if exit == ExitOK {
		exit = ExitRefused
	}
	return &RingError{Message: message, Exit: exit}
}

// encodeObject renders obj as one newline-terminated line without HTML escaping.
func encodeObject(obj envelopeObject) ([]byte, error) {
	var line bytes.Buffer
	encoder := json.NewEncoder(&line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(obj); err != nil {
		return nil, fmt.Errorf("encode: %w", err)
	}
	return line.Bytes(), nil
}

// wellFormedObject reports whether line is one JSON object that still carries format_version, which
// a redactor that replaced a key would have removed.
func wellFormedObject(line []byte) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(line, &fields); err != nil {
		return false
	}
	for _, key := range []string{"format_version", "index", "origin", "ok", "elapsed_ms"} {
		if _, present := fields[key]; !present {
			return false
		}
	}
	return true
}

// elapsed is the whole milliseconds since start.
func elapsed(start time.Time) int64 { return time.Since(start).Milliseconds() }

// emitObject writes obj to the run's stdout. A write that fails is reported on stderr and does
// not change the exit code of the statement it described.
func emitObject(inv Invocation, flags *globalFlags, obj envelopeObject) {
	if err := writeObject(inv.Stdout, flags.secrets, obj); err != nil {
		_, _ = fmt.Fprintf(inv.Stderr, "CLI error: %s\n", terminalSafeText(err.Error()))
	}
}

// emitInvocationError writes the index 0 object for a failure that belongs to no statement.
func emitInvocationError(inv Invocation, flags *globalFlags, err error) {
	if !flags.json {
		return
	}
	body := envelopeError(err)
	emitObject(inv, flags, envelopeObject{FormatVersion: envelopeFormatVersion, Index: 0, Origin: invocationOrigin, Error: &body})
}
