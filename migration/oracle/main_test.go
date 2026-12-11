package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestCheckReportsDifferencesAndContinues(t *testing.T) {
	input := strings.NewReader(`{"id":"changed","input":{"op":"server_line","member":{}},"want":{"server_line_b64":""}}
{"id":"after-change","input":{"op":"server_line","member":{}},"want":{"server_line_b64":"c2VydmVyLjA9OjI4ODg6Mzg4ODpwYXJ0aWNpcGFudDsyMTgx"}}
`)
	var diagnostics bytes.Buffer
	if err := run("check", input, io.Discard, &diagnostics); err == nil {
		t.Fatal("check passed with a changed expected result")
	}
	for _, want := range []string{
		`case "changed": difference`,
		"planned=2 executed=2 compared=2 differences=1 invalid=0",
	} {
		if !strings.Contains(diagnostics.String(), want) {
			t.Errorf("diagnostics missing %q\n%s", want, diagnostics.String())
		}
	}
}
