package cli

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// sourceKind says which flag a statement source came from.
type sourceKind int

const (
	sourceEval sourceKind = iota // -c / --eval: one statement
	sourceFile                   // -f / --file: one statement per non-blank line; "-" is stdin
)

// statementSource is one -c or -f occurrence, in command-line order.
type statementSource struct {
	Kind  sourceKind
	Value string
}

// statementSources collects the repeatable -c and -f flags in the order they were given, so
// `-c a -f x -c b` runs a, the lines of x, then b.
type statementSources struct{ list []statementSource }

// flag returns the flag.Value that records occurrences of kind into the shared list.
func (s *statementSources) flag(kind sourceKind) *sourceFlag {
	return &sourceFlag{sources: s, kind: kind}
}

// sourceFlag is the flag.Value of one name pair (-c/--eval or -f/--file).
type sourceFlag struct {
	sources *statementSources
	kind    sourceKind
}

func (f *sourceFlag) String() string { return "" }

// Set records one occurrence.
func (f *sourceFlag) Set(value string) error {
	f.sources.list = append(f.sources.list, statementSource{Kind: f.kind, Value: value})
	return nil
}

// statement is one HQL line with the place it came from, for error reports.
type statement struct {
	Index  int
	Origin string
	Text   string
}

// stdinSource is the -f value that names standard input.
const stdinSource = "-"

// usesStdin reports how many times -f - was given.
func (s *statementSources) stdinCount() int {
	count := 0
	for _, source := range s.list {
		if source.Kind == sourceFile && source.Value == stdinSource {
			count++
		}
	}
	return count
}

// readSources reads every source completely, in order. A statement is one line: blank lines are
// skipped and there is no comment syntax. An embedded newline in a -c value is refused, because it
// would be two statements and the second would fail to parse far from its cause.
func readSources(stdin io.Reader, sources statementSources) ([]statement, error) {
	var statements []statement
	evalCount := 0
	for _, source := range sources.list {
		if source.Kind == sourceEval {
			evalCount++
		}
	}
	evalSeen := 0
	for _, source := range sources.list {
		switch source.Kind {
		case sourceEval:
			evalSeen++
			origin := "-c"
			if evalCount > 1 {
				origin = fmt.Sprintf("-c#%d", evalSeen)
			}
			if strings.ContainsAny(source.Value, "\r\n") {
				return nil, fmt.Errorf("%s holds a newline, and a statement is one line. Give each statement its own -c, or put them one per line in a file and use -f <file>", origin)
			}
			if text := strings.TrimSpace(source.Value); text != "" {
				statements = append(statements, statement{Index: len(statements) + 1, Origin: origin, Text: text})
			}
		case sourceFile:
			name, reader := source.Value, stdin
			label := source.Value
			if source.Value == stdinSource {
				label = "stdin"
			} else {
				file, err := os.Open(source.Value)
				if err != nil {
					return nil, fmt.Errorf("cannot read the statement file: %w. Check the path given to -f", err)
				}
				content, readErr := io.ReadAll(file)
				_ = file.Close()
				if readErr != nil {
					return nil, fmt.Errorf("reading %s: %w", source.Value, readErr)
				}
				reader = strings.NewReader(string(content))
			}
			scanner := bufio.NewScanner(reader)
			scanner.Buffer(make([]byte, 0, 64*1024), 16<<20)
			for line := 1; scanner.Scan(); line++ {
				text := scanner.Text()
				if line == 1 {
					// A file saved by a Windows editor starts with a UTF-8 byte order mark.
					text = strings.TrimPrefix(text, "\ufeff")
				}
				if text = strings.TrimSpace(text); text != "" {
					statements = append(statements, statement{Index: len(statements) + 1, Origin: fmt.Sprintf("%s:%d", label, line), Text: text})
				}
			}
			if err := scanner.Err(); err != nil {
				return nil, fmt.Errorf("reading %s: %w", name, err)
			}
		}
	}
	if len(statements) == 0 {
		return nil, errors.New("there is no statement to run: -c was empty or the -f source had only blank lines. " +
			"Give a statement, for example: hoarddb -c 'show databases'")
	}
	return statements, nil
}
