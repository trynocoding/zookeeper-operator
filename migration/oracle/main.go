// Command oracle records and checks JSONL fixtures against the Go baseline.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

type fixture struct {
	ID    string          `json:"id"`
	Input json.RawMessage `json:"input"`
	Want  json.RawMessage `json:"want,omitempty"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: oracle {run|record|check}")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(mode string, input io.Reader, output, diagnostics io.Writer) error {
	if mode != "run" && mode != "record" && mode != "check" {
		return fmt.Errorf("unknown mode %q", mode)
	}
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	encoder := json.NewEncoder(output)
	seen := make(map[string]bool)
	var rows, executed, compared, differences, invalid int
	for scanner.Scan() {
		rows++
		var item fixture
		err := decodeFixture(scanner.Bytes(), mode, seen, &item)
		if err != nil {
			invalid++
			fmt.Fprintf(diagnostics, "line %d case %q: %v\n", rows, item.ID, err)
			continue
		}
		result, err := evaluate(item.Input)
		if err != nil {
			invalid++
			fmt.Fprintf(diagnostics, "line %d case %q: %v\n", rows, item.ID, err)
			continue
		}
		executed++
		got, err := json.Marshal(result)
		if err != nil {
			return err
		}
		switch mode {
		case "run":
			response := struct {
				ID     string          `json:"id"`
				Result json.RawMessage `json:"result"`
			}{ID: item.ID, Result: got}
			if err := encoder.Encode(response); err != nil {
				return err
			}
		case "record":
			item.Want = got
			if err := encoder.Encode(item); err != nil {
				return err
			}
		case "check":
			compared++
			equal, err := equalJSON(item.Want, got)
			if err != nil {
				return fmt.Errorf("case %q: %w", item.ID, err)
			}
			if !equal {
				differences++
				fmt.Fprintf(diagnostics, "line %d case %q: difference\n  want %s\n  got  %s\n", rows, item.ID, item.Want, got)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("reading line %d: %w", rows+1, err)
	}
	fmt.Fprintf(diagnostics, "mode=%s planned=%d executed=%d compared=%d differences=%d invalid=%d\n", mode, rows, executed, compared, differences, invalid)
	if rows == 0 || invalid > 0 || differences > 0 {
		return errors.New("oracle failed: input is empty, invalid, or differs from the baseline")
	}
	return nil
}

func decodeFixture(line []byte, mode string, seen map[string]bool, item *fixture) error {
	if err := decodeJSON(line, item); err != nil {
		return err
	}
	if item.ID == "" {
		return errors.New("id is required")
	}
	if seen[item.ID] {
		return errors.New("duplicate case id")
	}
	seen[item.ID] = true
	if mode == "run" && len(item.Want) > 0 {
		return errors.New("run requires a request without want")
	}
	if mode == "check" && (len(item.Want) == 0 || item.Want[0] != '{') {
		return errors.New("check requires a want object")
	}
	return nil
}

func decodeJSON(raw []byte, target any) error {
	if !json.Valid(raw) {
		return errors.New("expected one JSON value")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func equalJSON(want, got []byte) (bool, error) {
	canonical := func(raw []byte) ([]byte, error) {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		return json.Marshal(value)
	}
	left, err := canonical(want)
	if err != nil {
		return false, err
	}
	right, err := canonical(got)
	return bytes.Equal(left, right), err
}
