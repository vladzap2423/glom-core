package maxlocal

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

const (
	endpoint             = "wss://api.oneme.ru/websocket"
	origin               = "https://web.max.ru"
	headerUA             = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36"
	maxFrame             = 10 << 20
	maxDecoded           = 5 << 20
	maxCollectionEntries = 1 << 16
)

type fields = map[string]any

type frame struct {
	command     byte
	seq, opcode uint16
	body        fields
	decodeErr   wireFailure
}

func (f frame) encode() ([]byte, error) {
	var payload bytes.Buffer
	encoder := msgpack.NewEncoder(&payload)
	// Match the native widths of the service's MessagePack client. A page
	// length fits in a fixint even if its caller computed it as int64.
	encoder.UseCompactInts(f.command == 0 && (isSyncQuery(f.opcode) || f.opcode == 50))
	if err := encoder.Encode(f.body); err != nil {
		return nil, err
	}
	data := payload.Bytes()
	if len(data) > maxFrame {
		return nil, errors.New("MAX request too large")
	}
	header := make([]byte, 10, 10+len(data))
	header[0], header[1] = 10, f.command
	binary.BigEndian.PutUint16(header[2:], f.seq)
	binary.BigEndian.PutUint16(header[4:], f.opcode)
	binary.BigEndian.PutUint32(header[6:], uint32(len(data)))
	return append(header, data...), nil
}

func decodeFrame(data []byte) (frame, error) {
	if len(data) < 10 || data[0] != 10 {
		return frame{}, errors.New("Invalid MAX frame")
	}
	size := int(binary.BigEndian.Uint32(data[6:]) & 0x00ffffff)
	if size != len(data)-10 || size > maxFrame {
		return frame{}, errors.New("Invalid MAX frame length")
	}
	f := frame{command: data[1], seq: binary.BigEndian.Uint16(data[2:]), opcode: binary.BigEndian.Uint16(data[4:]), body: fields{}}
	payload := data[10:]
	if len(payload) == 0 {
		return f, nil
	}
	switch flags := data[6]; {
	case flags == 255:
		decoder, err := zstd.NewReader(bytes.NewReader(payload), zstd.WithDecoderMaxMemory(16<<20), zstd.WithDecoderConcurrency(1))
		if err != nil {
			return frame{}, err
		}
		defer decoder.Close()
		payload, err = io.ReadAll(io.LimitReader(decoder, maxDecoded+1))
		if err != nil || len(payload) > maxDecoded {
			return frame{}, errors.New("Invalid MAX compressed frame")
		}
	case flags != 0:
		buffer := make([]byte, maxDecoded)
		n, err := lz4.UncompressBlock(payload, buffer)
		if err != nil || n < 0 {
			return frame{}, errors.New("Invalid MAX compressed frame")
		}
		payload = buffer[:n]
	}
	if len(payload) != 0 {
		d := msgpack.NewDecoder(bytes.NewReader(payload))
		value, err := decodeValue(d, 0)
		if err != nil && f.command == 1 {
			switch f.opcode {
			case 19, 8:
				value, err = readLoginFields(payload, "", 0)
			case 32, 48, 49, 53:
				// Preserve required collections; never report missing data as an empty page.
				if selected, e := readLoginFields(payload, "", 0); e == nil {
					key := "chats"
					if f.opcode == 49 {
						key = "messages"
					}
					if f.opcode == 32 {
						key = "contacts"
						if selected[key] == nil {
							key = "contactInfos"
						}
					}
					if selected["error"] != nil || list(selected[key]) != nil || (f.opcode == 32 && object(selected[key]) != nil) {
						value, err = selected, nil
					}
				}
			}
		}
		if err != nil {
			return frame{}, err
		}
		body, ok := value.(fields)
		if !ok {
			return frame{}, errors.New("Invalid MAX map")
		}
		f.body = body
	}
	return f, nil
}

func decodeMap(d *msgpack.Decoder, depth int) (fields, error) {
	n, err := d.DecodeMapLen()
	if err != nil || n < 0 || n > maxCollectionEntries {
		return nil, errors.New("Invalid MAX map")
	}
	m := make(fields, min(n, 1024))
	for i := 0; i < n; i++ {
		key, err := decodeMapKey(d, depth+1)
		if err != nil {
			return nil, err
		}
		value, err := decodeValue(d, depth+1)
		if err != nil {
			return nil, err
		}
		m[key] = value
	}
	return m, nil
}

func decodeMapKey(d *msgpack.Decoder, depth int) (string, error) {
	code, err := d.PeekCode()
	if err != nil {
		return "", err
	}
	switch {
	case msgpcode.IsString(code):
		return d.DecodeString()
	case msgpcode.IsBin(code):
		key, err := d.DecodeBytes()
		if err != nil {
			return "", err
		}
		if !utf8.Valid(key) {
			return hex.EncodeToString(key), nil
		}
		return string(key), nil
	case code >= msgpcode.Uint8 && code <= msgpcode.Uint64:
		key, err := d.DecodeUint64()
		return strconv.FormatUint(key, 10), err
	case msgpcode.IsFixedNum(code) || (code >= msgpcode.Int8 && code <= msgpcode.Int64):
		key, err := d.DecodeInt64()
		return strconv.FormatInt(key, 10), err
	case msgpcode.IsExt(code), code == msgpcode.Float, code == msgpcode.Double:
		// IDs may use the same MessagePack wrapper on either side of a map.
		key, err := decodeValue(d, depth)
		if err != nil {
			return "", err
		}
		switch v := key.(type) {
		case uint64:
			return strconv.FormatUint(v, 10), nil
		case float32:
			key = float64(v)
		case []byte:
			if utf8.Valid(v) {
				return string(v), nil
			}
			return hex.EncodeToString(v), nil
		}
		if normalized := identifier(key); normalized != "" {
			return normalized, nil
		}
	}
	return "", errors.New("Invalid MAX map key")
}

func decodeValue(d *msgpack.Decoder, depth int) (any, error) {
	if depth > 64 {
		return nil, errors.New("MAX payload nesting limit")
	}
	code, err := d.PeekCode()
	if err != nil {
		return nil, err
	}
	switch {
	case msgpcode.IsFixedMap(code) || code == msgpcode.Map16 || code == msgpcode.Map32:
		return decodeMap(d, depth)
	case msgpcode.IsFixedArray(code) || code == msgpcode.Array16 || code == msgpcode.Array32:
		size, err := d.DecodeArrayLen()
		if err != nil || size > maxCollectionEntries || size < 0 {
			return nil, errors.New("Invalid MAX array")
		}
		result := make([]any, 0, min(size, 1024))
		for range size {
			item, err := decodeValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			result = append(result, item)
		}
		return result, nil
	case msgpcode.IsExt(code):
		code, size, err := d.DecodeExtHeader()
		if err != nil || size < 0 || size > maxDecoded {
			return nil, errors.New("Invalid MAX extension")
		}
		if code != 1 {
			_, err := io.CopyN(io.Discard, d.Buffered(), int64(size))
			return nil, err
		}
		item := &io.LimitedReader{R: d.Buffered(), N: int64(size)}
		wrapped := msgpack.NewDecoder(item)
		value, err := decodeValue(wrapped, depth+1)
		if err != nil {
			return nil, err
		}
		if _, err := wrapped.PeekCode(); err != io.EOF || item.N != 0 {
			return nil, errors.New("Invalid MAX wrapped extension length")
		}
		return value, nil
	default:
		return d.DecodeInterface()
	}
}

type apiError struct{ code string }

func (e apiError) Error() string { return "MAX rejected the request" }

// These labels contain no data received from the service.
type wireFailure string

func (e wireFailure) Error() string { return "MAX transport: " + string(e) }

const (
	wireClosed   wireFailure = "CLOSED"
	wireWrite    wireFailure = "WRITE"
	wireTimeout  wireFailure = "TIMEOUT"
	wireFrame    wireFailure = "FRAME"
	wireLarge    wireFailure = "SIZE"
	wireDecode   wireFailure = "DECODE"
	wirePacked   wireFailure = "PACKED"
	wireQueue    wireFailure = "QUEUE"
	wireMismatch wireFailure = "MISMATCH"
)

type wire struct {
	closeKind          string // published by closing done
	lastOp             uint16
	lastRequestFailure string // provider loop only, never raw server data
	pending            atomic.Uint32
	missed             atomic.Bool
	failure            wireFailure // published by closing done

	conn   *websocket.Conn
	frames chan frame
	events chan frame
	wake   chan<- struct{}
	done   chan struct{}
	seq    uint16
}

func connect(ctx context.Context, address string) (*wire, error) {
	return connectWithWake(ctx, address, nil)
}

func connectWithWake(ctx context.Context, address string, wake chan<- struct{}) (*wire, error) {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, address, http.Header{
		"Origin": {origin}, "User-Agent": {headerUA},
	})
	if err != nil {
		return nil, errors.New("Could not connect to MAX")
	}
	conn.SetReadLimit(maxFrame + 10)
	w := &wire{wake: wake, conn: conn, frames: make(chan frame, 8), events: make(chan frame, 256), done: make(chan struct{})}
	go w.read()
	return w, nil
}

func (w *wire) read() {
	defer close(w.done)
	defer w.conn.Close()
	for {
		kind, data, err := w.conn.ReadMessage()
		if err != nil {
			w.failure = wireClosed
			var closeErr *websocket.CloseError
			if errors.As(err, &closeErr) {
				switch closeErr.Code {
				case websocket.CloseNormalClosure:
					w.closeKind = "NORMAL"
				case websocket.CloseGoingAway:
					w.closeKind = "AWAY"
				case websocket.CloseProtocolError:
					w.closeKind = "PROTOCOL"
				case websocket.CloseAbnormalClosure:
					w.closeKind = "EOF"
				case websocket.ClosePolicyViolation:
					w.closeKind = "POLICY"
				default:
					w.closeKind = "PEER"
				}
			} else {
				w.closeKind = "IO"
			}
			if errors.Is(err, websocket.ErrReadLimit) || websocket.IsCloseError(err, websocket.CloseMessageTooBig) {
				w.failure = wireLarge
			}
			return
		}
		if kind != websocket.BinaryMessage {
			w.failure = wireFrame
			return
		}
		if failure := w.route(data); failure != "" {
			w.failure = failure
			return
		}
	}
}

// One websocket message may contain several length-prefixed protocol packets.
// Match only the in-flight response. Unused notifications must not consume
// space reserved for chat and media events during the initial sync.
func (w *wire) route(data []byte) wireFailure {
	for len(data) > 0 {
		if len(data) < 10 || data[0] != 10 {
			return wireFrame
		}
		end := 10 + int(binary.BigEndian.Uint32(data[6:])&0xffffff)
		if end > len(data) || end > maxFrame+10 {
			return wireFrame
		}
		packet := data[:end]
		data = data[end:]
		seq := binary.BigEndian.Uint16(packet[2:])
		op := binary.BigEndian.Uint16(packet[4:])
		reply := packet[1] == 1 || packet[1] == 3
		if reply {
			if w.pending.Load() != uint32(seq)+1 {
				continue
			}
		} else {
			switch op {
			case 67, 128, 131, 135, 136, 142:
			default:
				continue
			}
		}
		f, err := decodeFrame(packet)
		if err != nil {
			if !reply {
				// A bad asynchronous notification is not a failed response.
				// Ask the sync loop for a fresh chat list after login.
				w.missed.Store(true)
				continue
			}
			var detail wireFailure
			if !errors.As(err, &detail) {
				switch err.Error() {
				case "Invalid MAX map":
					detail = "DECODE_ROOT"
				case "Invalid MAX compressed frame":
					detail = wirePacked
				default:
					detail = wireDecode
				}
			}
			if !isSyncQuery(op) {
				return detail
			}
			// Framing and sequence are intact. Fail just this read operation.
			f = frame{seq: seq, opcode: op, command: packet[1], decodeErr: detail}
		}
		if reply {
			if !w.pending.CompareAndSwap(uint32(seq)+1, 0) {
				continue
			}
			select {
			case w.frames <- f:
			default:
				return wireQueue
			}
		} else {
			select {
			case w.events <- f:
				select {
				case w.wake <- struct{}{}:
				default:
				}
			default:
				return wireQueue
			}
		}
	}
	return ""
}

func isSyncQuery(op uint16) bool {
	return op == 32 || op == 48 || op == 49 || op == 53
}

// Client.mu serializes requests. Never accept a reply from an earlier request.
func (w *wire) invoke(ctx context.Context, opcode uint16, body fields) (fields, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-w.done:
		return nil, w.failure
	default:
	}
	timeout := 12 * time.Second
	if opcode == 19 || opcode == 8 {
		timeout = 30 * time.Second
	}
	w.lastOp = opcode
	result, err := w.request(ctx, opcode, body, timeout)
	w.lastRequestFailure = ""
	var failure wireFailure
	if errors.As(err, &failure) {
		w.lastRequestFailure = "OP" + strconv.Itoa(int(opcode)) + "_" + string(failure)
	}
	return result, err
}

func (w *wire) request(ctx context.Context, opcode uint16, body fields, timeout time.Duration) (fields, error) {
	w.seq++
	f := frame{seq: w.seq, opcode: opcode, body: body}
	message, err := f.encode()
	if err != nil {
		return nil, err
	}
	w.pending.Store(uint32(f.seq) + 1)
	defer w.pending.Store(0)
	w.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err = w.conn.WriteMessage(websocket.BinaryMessage, message); err != nil {
		w.conn.Close()
		return nil, wireWrite
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var response frame
	select {
	case response = <-w.frames:
	case <-timer.C:
		if opcode != 1 && !isSyncQuery(opcode) {
			w.conn.Close()
			return nil, wireTimeout
		}
		// Either cancel before route claims the sequence, or collect the
		// reply it has already claimed. Never leave it for the next request.
		if w.pending.CompareAndSwap(uint32(f.seq)+1, 0) {
			return nil, wireTimeout
		}
		select {
		case response = <-w.frames:
		case <-w.done:
			return nil, w.failure
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case <-ctx.Done():
		w.conn.Close()
		return nil, ctx.Err()
	case <-w.done:
		// A close immediately following a valid reply must not race it.
		select {
		case response = <-w.frames:
		default:
			return nil, w.failure
		}
	}
	if response.seq != f.seq || (response.opcode != opcode && response.command != 3) {
		w.conn.Close()
		return nil, wireMismatch
	}
	if response.decodeErr != "" {
		return nil, response.decodeErr
	}
	if response.command == 3 {
		return nil, apiError{code: text(response.body["error"]) + ":" + text(response.body["message"])}
	}
	return response.body, nil
}
