package maxlocal

import (
	"bytes"
	"io"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// Login can contain server configuration and features that are not part of
// the account model. If the full decoder cannot represent an optional field,
// walk the MessagePack boundaries again, retaining only the fields we use.
// No scanning for tokens or IDs in arbitrary byte strings.
type loginReader struct {
	data []byte
	r    *bytes.Reader
	d    *msgpack.Decoder
}

func loginBytes(data []byte) loginReader {
	r := bytes.NewReader(data)
	return loginReader{data, r, msgpack.NewDecoder(r)}
}

// Skip only scalar values with Decoder.Skip. Recurse explicitly on containers
// so a malformed payload cannot evade the depth and collection limits.
func (p loginReader) skip(depth int) error {
	if depth > 64 {
		return wireFailure("DECODE_DEPTH")
	}
	code, err := p.d.PeekCode()
	if err != nil {
		return err
	}
	var n, mul int
	switch {
	case msgpcode.IsFixedMap(code) || code == msgpcode.Map16 || code == msgpcode.Map32:
		n, err = p.d.DecodeMapLen()
		mul = 2
	case msgpcode.IsFixedArray(code) || code == msgpcode.Array16 || code == msgpcode.Array32:
		n, err = p.d.DecodeArrayLen()
		mul = 1
	default:
		return p.d.Skip()
	}
	if err != nil || n < 0 || n > maxCollectionEntries {
		return wireFailure("DECODE_COUNT")
	}
	for range n * mul {
		if err = p.skip(depth + 1); err != nil {
			return err
		}
	}
	return nil
}

func (p loginReader) next(depth int) ([]byte, error) {
	start := len(p.data) - p.r.Len()
	if err := p.skip(depth); err != nil {
		return nil, err
	}
	return p.data[start : len(p.data)-p.r.Len()], nil
}

func readLoginFields(data []byte, scope string, depth int) (fields, error) {
	if depth > 64 {
		return nil, wireFailure("DECODE_DEPTH")
	}
	p := loginBytes(data)
	code, err := p.d.PeekCode()
	if err != nil {
		return nil, wireFailure("DECODE_EMPTY")
	}
	if msgpcode.IsExt(code) {
		kind, size, e := p.d.DecodeExtHeader()
		if e != nil || kind != 1 || size != p.r.Len() || size > maxDecoded {
			return nil, wireFailure("DECODE_WRAPPER")
		}
		return readLoginFields(data[len(data)-size:], scope, depth+1)
	}
	if !msgpcode.IsFixedMap(code) && code != msgpcode.Map16 && code != msgpcode.Map32 {
		return nil, wireFailure("DECODE_SHAPE")
	}
	n, err := p.d.DecodeMapLen()
	if err != nil || n < 0 || n > maxCollectionEntries {
		return nil, wireFailure("DECODE_COUNT")
	}
	out := fields{}
	for range n {
		kb, e := p.next(depth + 1)
		if e != nil {
			return nil, wireFailure("DECODE_KEY")
		}
		raw, e := p.next(depth + 1)
		if e != nil {
			return nil, wireFailure("DECODE_LENGTH")
		}
		key, e := decodeMapKey(loginBytes(kb).d, depth+1)
		if e != nil {
			continue
		}
		path := scope + key
		switch path {
		case "profile", "profile.contact", "config", "login2Flags", "profile.contact.id", "config.hash",
			"login2Flags.profileEnabled", "login2Flags.configEnabled", "login2Flags.contactEnabled",
			"time", "error", "message", "token", "contacts", "contactInfos", "chats", "messages":
		default:
			continue
		}
		if _, duplicate := out[key]; duplicate {
			return nil, wireFailure("DECODE_DUPLICATE")
		}
		if raw[0] == msgpcode.Nil {
			out[key] = nil
			continue
		}
		switch path {
		case "profile", "profile.contact", "config", "login2Flags":
			value, err := readLoginFields(raw, path+".", depth+1)
			if err != nil {
				if path == "config" {
					continue
				}
				return nil, err
			}
			out[key] = value
		default:
			value, err := decodeValue(loginBytes(raw).d, depth+1)
			if err != nil {
				switch path {
				case "chats", "contacts", "contactInfos", "messages", "message", "config.hash", "time":
					continue
				default:
					return nil, wireFailure("DECODE_FIELD")
				}
			}
			out[key] = value
		}
	}
	if _, err = p.d.PeekCode(); err != io.EOF {
		return nil, wireFailure("DECODE_TRAILING")
	}
	return out, nil
}
