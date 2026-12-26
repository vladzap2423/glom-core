// direct is a private, single-account process. The first 32 stdin bytes are
// the storage key. Subsequent lines are JSON requests. Never log requests.
package main

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"regexp"
	"sync"

	"github.com/vladzap2423/pingvela-core/bridge"
)

type request struct {
	ID        uint64          `json:"rid,omitempty"`
	Op        string          `json:"op"`
	Source    string          `json:"source"`
	Dir       string          `json:"dir"`
	Slot      string          `json:"slot"`
	TDLibPath string          `json:"tdlibPath"`
	APIID     int64           `json:"apiId"`
	APIHash   string          `json:"apiHash"`
	Input     json.RawMessage `json:"input"`
}
type response struct {
	ID     uint64          `json:"rid,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

var safeCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

func failure(err error) response {
	if safeCode.MatchString(err.Error()) {
		return response{Error: err.Error()}
	}
	return response{Error: "PROVIDER_ERROR"}
}

type caller interface {
	Call(string, string) (string, error)
	Close() error
}

func serve(r io.Reader, w io.Writer, key []byte, open func(string, string, string, []byte) (caller, error)) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), 36<<20)
	encoder := json.NewEncoder(w)
	var client caller
	var writes sync.Mutex
	var work sync.WaitGroup
	// Only numbered reads can overtake other requests. Writes keep FIFO order,
	// legacy .NET callers get the original strictly sequential wire format.
	workers := make(chan struct{}, 8)
	serial := make(chan request, 16)
	emit := func(id uint64, res response) {
		res.ID = id
		writes.Lock()
		defer writes.Unlock()
		_ = encoder.Encode(res)
	}
	run := func(req request) {
		defer work.Done()
		input := string(req.Input)
		if input == "" {
			input = "{}"
		}
		result, err := client.Call(req.Op, input)
		if err != nil {
			emit(req.ID, failure(err))
			return
		}
		emit(req.ID, response{Result: json.RawMessage(result)})
	}
	go func() {
		for req := range serial {
			run(req)
		}
	}()
	defer func() {
		close(serial)
		work.Wait()
		if client != nil {
			_ = client.Close()
		}
	}()
	for scanner.Scan() {
		var req request
		if json.Unmarshal(scanner.Bytes(), &req) != nil {
			emit(0, response{Error: "INVALID_INPUT"})
			continue
		}
		if client == nil {
			if req.Op != "open" {
				emit(req.ID, response{Error: "NOT_OPEN"})
				continue
			}
			var opened caller
			var err error
			if req.Source == "Telegram" && (req.TDLibPath != "" || req.APIID != 0 || req.APIHash != "") {
				opened, err = bridge.OpenTelegram(req.Dir, req.Slot, key, req.TDLibPath, req.APIID, req.APIHash)
				req.APIHash = ""
			} else {
				opened, err = open(req.Source, req.Dir, req.Slot, key)
			}
			clear(key)
			if err != nil {
				emit(req.ID, failure(err))
				return
			}
			client = opened
			emit(req.ID, response{Result: json.RawMessage("true")})
			continue
		}
		switch req.Op {
		case "close":
			work.Wait()
			err := client.Close()
			client = nil
			if err != nil {
				emit(req.ID, failure(err))
			} else {
				emit(req.ID, response{Result: json.RawMessage("true")})
			}
			return
		case "open":
			emit(req.ID, response{Error: "BUSY"})
			continue
		}
		work.Add(1)
		if req.ID == 0 {
			run(req)
			continue
		}
		switch req.Op {
		case "changes", "chats", "messages", "search", "draft", "avatar", "download", "status", "accountPhone", "capabilities":
			workers <- struct{}{}
			go func() { defer func() { <-workers }(); run(req) }()
		default:
			serial <- req
		}
	}
}
func main() {
	protocol := os.Stdout
	null, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		return
	}
	defer null.Close()
	os.Stdout = null
	os.Stderr = null
	reader := bufio.NewReader(os.Stdin)
	key := make([]byte, 32)
	defer clear(key)
	if _, err := io.ReadFull(reader, key); err != nil {
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "--backup" {
		backupCommand(reader, protocol, key)
		return
	}
	serve(reader, protocol, key, func(s, d, u string, k []byte) (caller, error) { return bridge.Open(s, d, u, k) })
}
