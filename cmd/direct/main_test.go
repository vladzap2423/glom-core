package main

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"
)

type fixture struct {
	busy chan struct{}
	done chan struct{}
}

func (f *fixture) Call(op, _ string) (string, error) {
	if op == "download" {
		close(f.busy)
		<-f.done
	}
	if op == "messages" {
		<-f.busy
	}
	return "true", nil
}
func (f *fixture) Close() error { return nil }
func TestLocalHistoryPassesSlowMediaAndCloseDrains(t *testing.T) {
	f := &fixture{make(chan struct{}), make(chan struct{})}
	r, w := io.Pipe()
	defer r.Close()
	timer := time.AfterFunc(3*time.Second, func() { r.Close() })
	defer timer.Stop()
	go func() {
		defer w.Close()
		serve(strings.NewReader(`{"op":"open"}
{"op":"download","rid":1}
{"op":"messages","rid":2}
{"op":"close","rid":3}
`), w, make([]byte, 32), func(string, string, string, []byte) (caller, error) { return f, nil })
	}()
	decoder := json.NewDecoder(r)
	for _, want := range []uint64{0, 2, 1, 3} {
		var res response
		if err := decoder.Decode(&res); err != nil || res.ID != want || string(res.Result) != "true" {
			t.Fatal(res, err)
		}
		if want == 2 {
			close(f.done)
		}
	}
}

type failedOpen struct{ fixture }

func (*failedOpen) Close() error { panic("closed a provider that never opened") }

func TestFailedOpenDoesNotCloseTypedNil(t *testing.T) {
	var out strings.Builder
	serve(strings.NewReader(`{"op":"open","rid":3}`+"\n"), &out, make([]byte, 32), func(string, string, string, []byte) (caller, error) { var p *failedOpen; return p, io.ErrUnexpectedEOF })
	var result response
	if json.Unmarshal([]byte(out.String()), &result) != nil || result.ID != 3 || result.Error != "PROVIDER_ERROR" {
		t.Fatalf("invalid result: %s", out.String())
	}
}
