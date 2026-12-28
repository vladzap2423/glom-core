// Package history keeps each mobile provider's cache in a dedicated SQLCipher file.
package history

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	_ "github.com/mutecomm/go-sqlcipher/v4"

	"github.com/vladzap2423/glom-core/core"
	"github.com/vladzap2423/glom-core/internal/sqlfile"
)

type Store struct {
	db           *sql.DB
	slot, source string
	mu           sync.Mutex
	feed         *core.Feed
	wakeOutbox   chan struct{}
	closed       bool
}

var invalid = errors.New("INVALID_INPUT")

func Open(dir, slot, source string, key []byte) (*Store, error) {
	if len(key) != 32 || slot == "" || source == "" {
		return nil, invalid
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pingvela/history/v1/" + source + "/" + slot))
	u := sqlfile.URL(filepath.Join(dir, "messages.db"))
	db, e := sql.Open("sqlite3", u.String()+"?_pragma_key=x'"+hex.EncodeToString(mac.Sum(nil))+"'&_busy_timeout=5000&_foreign_keys=1")
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	var cipher string
	if e = db.QueryRow("pragma cipher_version").Scan(&cipher); e != nil || cipher == "" {
		db.Close()
		return nil, errors.New("CIPHER_REQUIRED")
	}
	_, e = db.Exec(`pragma temp_store=memory;pragma secure_delete=on;pragma journal_mode=WAL;
 create table if not exists chats(id text primary key,title text not null,folded_title text not null default '',unread integer not null default 0,draft text not null default '');
 create table if not exists local_names(chat text primary key references chats(id) on delete cascade,name text not null);
 create table if not exists messages(seq integer primary key autoincrement,chat text references chats(id) on delete cascade,id text,t integer,author text,body text,folded text,payload blob,unique(chat,id));
 create table if not exists revoked(chat text,id text,primary key(chat,id));
 create trigger if not exists reject_replays before insert on messages when exists(select 1 from revoked where chat=new.chat and id=new.id) begin select raise(ignore); end;
 create index if not exists bychat on messages(chat,t,seq);
 create index if not exists bytime on messages(t,seq);` + outboxSchema)
	if e == nil {
		_, e = db.Exec("update outbox set state='uncertain', updated_at=? where state='sending'", time.Now().UnixMilli())
	}
	if e != nil {
		db.Close()
		return nil, errors.New("HISTORY_OPEN_FAILED")
	}
	return &Store{db: db, slot: slot, source: source, feed: core.NewFeed(), wakeOutbox: make(chan struct{}, 1)}, nil
}
func (s *Store) scope() core.Scope      { return core.Scope{Source: s.source, Slot: s.slot} }
func (s *Store) Key(chat string) string { return s.scope().Key(chat) }
func (s *Store) ChatID(key string) (string, error) {
	id, err := s.scope().ChatID(key)
	if err != nil {
		return "", invalid
	}
	return id, nil
}
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.feed.Close()
	return s.db.Close()
}
func (s *Store) Clear() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("delete from outbox;delete from chats;delete from revoked"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.feed.Publish(core.Reset, "")
	_, err = s.db.Exec("pragma wal_checkpoint(truncate)")
	return err
}
func (s *Store) Chat(id, title string, unread int) error {
	return s.upsertChat(id, title, unread, false)
}

// ChatPlaceholder retains a known name while a provider refreshes its directory.
func (s *Store) ChatPlaceholder(id, title string, unread int) error {
	return s.upsertChat(id, title, unread, true)
}

func (s *Store) upsertChat(id, title string, unread int, placeholder bool) error {
	if id == "" {
		return invalid
	}
	r, e := s.db.Exec(`insert into chats(id,title,folded_title,unread) values(?,?,?,max(0,?)) on conflict(id) do update set
 folded_title=case when excluded.title='' or (?5 and chats.title<>'' and chats.title<>chats.id) then chats.folded_title else excluded.folded_title end,
 title=case when excluded.title='' or (?5 and chats.title<>'' and chats.title<>chats.id) then chats.title else excluded.title end,
 unread=case when ?4<0 then chats.unread else excluded.unread end
 where (excluded.title<>'' and chats.title<>excluded.title and (not ?5 or chats.title='' or chats.title=chats.id))
    or (?4 >=0 and chats.unread<>excluded.unread)`, id, title, strings.ToLower(title), unread, placeholder)
	if e == nil {
		if n, _ := r.RowsAffected(); n > 0 {
			s.feed.Publish(core.Chat, s.Key(id))
		}
	}
	return e
}
func str(v any) string { x, _ := v.(string); return x }
func number(v any, d int64) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	case float64:
		if float64(int64(x)) == x {
			return int64(x)
		}
	}
	return d
}

const upsertMessage = `insert into messages(chat,id,t,author,body,folded,payload) values(?,?,?,?,?,?,?)
 on conflict(chat,id) do update set t=case when messages.t=0 then excluded.t else messages.t end,author=excluded.author,body=excluded.body,folded=excluded.folded,payload=excluded.payload
 where payload<>excluded.payload`

func (s *Store) Put(chat string, m map[string]any) error {
	id, body := str(m["id"]), str(m["body"])
	t := number(m["time"], -1)
	if id == "" || chat == "" || t < 0 {
		return invalid
	}
	raw, e := json.Marshal(m)
	if e != nil {
		return e
	}
	tx, e := s.db.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if _, e = tx.Exec("insert or ignore into chats(id,title) values(?,'')", chat); e != nil {
		return e
	}
	if m["_unread"] == true {
		if _, e = tx.Exec("update chats set unread=unread+1 where id=? and not exists(select 1 from messages where chat=? and id=?) and not exists(select 1 from revoked where chat=? and id=?)", chat, chat, id, chat, id); e != nil {
			return e
		}
	}
	r, e := tx.Exec(upsertMessage, chat, id, t, str(m["author"]), body, strings.ToLower(body), raw)
	if e != nil {
		return e
	}
	if e = tx.Commit(); e == nil {
		if n, _ := r.RowsAffected(); n > 0 {
			s.feed.Publish(core.Messages, s.Key(chat))
		}
	}
	return e
}

// Oldest returns the first local message in the same stable order as messages.
func (s *Store) Oldest(chat string) (map[string]any, error) {
	var data []byte
	if err := s.db.QueryRow("select payload from messages where chat=? order by t,seq limit 1", chat).Scan(&data); err != nil {
		return nil, err
	}
	var out map[string]any
	err := json.Unmarshal(data, &out)
	return out, err
}

func (s *Store) Get(chat, id string) (map[string]any, error) {
	var data []byte
	if e := s.db.QueryRow("select payload from messages where chat=? and id=?", chat, id).Scan(&data); e != nil {
		return nil, e
	}
	var out map[string]any
	e := json.Unmarshal(data, &out)
	return out, e
}
func (s *Store) Watch(ctx context.Context, in map[string]any) (any, error) {
	wait := number(in["waitMs"], 0)
	if wait < 0 || wait > 20000 {
		return nil, invalid
	}
	batch, err := s.feed.Wait(ctx, str(in["since"]), time.Duration(wait)*time.Millisecond)
	if err != nil {
		return nil, err
	}
	result := map[string]any{"cursor": batch.Cursor, "changed": batch.Changed}
	if in["details"] == true {
		result["reset"] = batch.Reset
		if len(batch.Events) > 0 {
			result["events"] = batch.Events
		}
	}
	return result, nil
}
func (s *Store) ConnectionChanged() { s.feed.Publish(core.Connection, "") }
func (s *Store) NamesChanged()      { s.feed.Publish(core.Names, "") }
func (s *Store) Call(op string, in map[string]any) (any, error) {
	return s.CallWithNames(op, in, nil)
}

// Resolve aliases from a separate account contact store at read time. The
// callback must not re-enter this store while the SQLite cursor is open.
func (s *Store) CallWithNames(op string, in map[string]any, resolve func(string, string) string) (any, error) {
	return s.query(op, in, resolve, "")
}

// WhatsAppMessages reads both verified addresses without rewriting stored chat IDs.
// The shared seq cursor orders simultaneous deliveries across the two histories.
func (s *Store) WhatsAppMessages(in map[string]any, resolve func(string, string) string, peer string) (any, error) {
	if s.source != "WhatsApp" || peer == "" {
		return nil, invalid
	}
	return s.query("messages", in, resolve, peer)
}

func (s *Store) query(op string, in map[string]any, resolve func(string, string) string, peer string) (any, error) {
	if op == "changes" {
		return s.Watch(context.Background(), in)
	}
	take := number(in["take"], 60)
	offset := number(in["offset"], 0)
	if take < 1 || take > 250 || offset < 0 {
		return nil, invalid
	}
	q := strings.ToLower(strings.TrimSpace(str(in["query"])))
	result := []map[string]any{}
	if op == "chats" {
		if src := str(in["source"]); src != "" && src != s.source {
			return result, nil
		}
		// Filter in SQL, never by interpolating a chat identifier into the statement.
		filter := ""
		args := []any{q, q, in["unread"] == true}
		if raw, exists := in["keys"]; exists {
			keys, ok := raw.([]any)
			if !ok || len(keys) == 0 || len(keys) > core.MaxKeys {
				return nil, invalid
			}
			filter = " and c.id in (" + strings.Repeat("?,", len(keys)-1) + "?)"
			for _, k := range keys {
				id, err := s.ChatID(str(k))
				if err != nil {
					return nil, invalid
				}
				args = append(args, id)
			}
		}
		rows, e := s.db.Query(`select c.id,c.title,n.name,c.unread,m.id,m.t,substr(m.body,1,180),m.seq,
        case when trim(m.body, char(9,10,13,32))='' or m.body like '［%］' or m.body='[Сообщение]'
             then m.payload end,
        case when ?='' then 1 else exists(select 1 from messages h where h.chat=c.id and instr(h.folded,?)) end
        from chats c left join local_names n on n.chat=c.id left join messages m on m.seq=(select seq from messages where chat=c.id order by t desc,seq desc limit 1) where (?=0 or c.unread>0)`+filter+" order by m.t desc,c.id", args...)
		if e != nil {
			return nil, e
		}
		defer rows.Close()
		for rows.Next() {
			var id, title string
			var alias any
			var n int
			var last, t, preview, seq any
			var media []byte
			var match int
			if e = rows.Scan(&id, &title, &alias, &n, &last, &t, &preview, &seq, &media, &match); e != nil {
				return nil, e
			}
			if match != 0 && offset > 0 {
				offset--
				continue
			}
			if name := str(alias); name != "" {
				title = name
			} else if resolve != nil && s.source != "MAX" {
				title = resolve(id, title)
			}
			if match == 0 && !strings.Contains(strings.ToLower(title), q) {
				continue
			}
			if offset > 0 {
				offset--
				continue
			}
			if title == "" {
				title = id
			}
			result = append(result, map[string]any{"key": s.Key(id), "source": s.source, "account": s.slot, "id": id, "title": title, "nickname": alias, "unread": n, "hasGap": false, "lastId": last, "lastTime": t, "preview": preview})
			// Older messages already contain the attachment type. Never expose the payload to the chat list.
			if len(media) > 0 {
				var info struct{ Files []struct{ Kind string } }
				if json.Unmarshal(media, &info) == nil && len(info.Files) > 0 && info.Files[0].Kind != "" {
					result[len(result)-1]["previewKind"] = info.Files[0].Kind
				}
			}
			if s.source == "WhatsApp" && in["pairAddresses"] == true {
				result[len(result)-1]["lastSeq"] = seq
			}
			if int64(len(result)) == take {
				break
			}
		}
		return result, rows.Err()
	}
	chat, e := s.ChatID(str(in["key"]))
	if e != nil && op != "search" {
		return nil, e
	}
	switch op {
	case "setLocalName":
		name, ok := in["name"].(string)
		name = strings.TrimSpace(name)
		if !ok || len([]rune(name)) > 80 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return nil, invalid
		}
		if name == "" {
			_, e = s.db.Exec("delete from local_names where chat=?", chat)
		} else {
			var r sql.Result
			r, e = s.db.Exec("insert or replace into local_names(chat,name) select id,? from chats where id=?", name, chat)
			if e == nil {
				if count, _ := r.RowsAffected(); count == 0 {
					return nil, invalid
				}
			}
		}
		if e != nil {
			return nil, e
		}
		s.feed.Publish(core.Chat, s.Key(chat))
		return map[string]any{"ok": true}, nil
	case "draft", "saveDraft":
		if op == "saveDraft" {
			text, ok := in["text"].(string)
			if !ok || len([]rune(text)) > 4000 {
				return nil, invalid
			}
			if _, e = s.db.Exec("update chats set draft=? where id=?", text, chat); e != nil {
				return nil, e
			}
			s.feed.Publish(core.Draft, s.Key(chat))
		}
		var text string
		e = s.db.QueryRow("select draft from chats where id=?", chat).Scan(&text)
		return map[string]any{"text": text}, e
	case "markRead":
		r, e := s.db.Exec("update chats set unread=0 where id=? and (select id from messages where chat=? order by t desc,seq desc limit 1) is ?", chat, chat, in["lastId"])
		if e != nil {
			return nil, e
		}
		if n, _ := r.RowsAffected(); n == 0 {
			return nil, errors.New("CHANGED_CHAT")
		}
		s.feed.Publish(core.Read, s.Key(chat))
		return map[string]any{"ok": true}, nil
	case "messages", "search":
		if op == "search" && q == "" {
			return nil, invalid
		}
		sqlText := "select m.chat,m.id,m.seq,m.t,m.body,m.author,m.payload,c.title,n.name from messages m join chats c on c.id=m.chat left join local_names n on n.chat=m.chat where instr(m.folded,?)"
		args := []any{q}
		displayKey := s.Key(chat)
		if peer != "" {
			// Exclude repeated IDs before applying cursors, including a duplicate on a later page.
			sqlText += ` and m.chat in (?,?) and not exists (
               select 1 from messages other where other.chat=case when m.chat=? then ? else ? end
               and other.id=m.id and (other.t,other.seq)>(m.t,m.seq))
               and not exists (select 1 from revoked r where r.chat in (?,?) and r.id=m.id)`
			args = append(args, chat, peer, chat, peer, chat, chat, peer)
		} else if op == "messages" {
			sqlText += " and m.chat=?"
			args = append(args, chat)
		}
		if b, ok := in["before"].(map[string]any); ok {
			sqlText += " and (m.t,m.seq)<(?,?)"
			args = append(args, number(b["t"], 0), number(b["row"], 0))
		}
		order := " order by m.t desc,m.seq desc"
		// Local incremental consumers need the first unseen rows, not just
		// the most recent page. A timestamp alone can skip simultaneous events.
		if in["after"] != nil {
			a, ok := in["after"].(map[string]any)
			t, seq := number(a["t"], -1), number(a["row"], -1)
			if !ok || op != "messages" || in["localOnly"] != true || in["before"] != nil || t < 0 || seq < 0 {
				return nil, invalid
			}
			sqlText += " and (m.t,m.seq)>(?,?)"
			args = append(args, t, seq)
			order = " order by m.t,m.seq"
		}
		rows, e := s.db.Query(sqlText+order, args...)
		if e != nil {
			return nil, e
		}
		defer rows.Close()
		for rows.Next() {
			var id, body, author, title string
			var seq, t int64
			var raw []byte
			var alias any
			if e = rows.Scan(&chat, &id, &seq, &t, &body, &author, &raw, &title, &alias); e != nil {
				return nil, e
			}
			m := map[string]any{"key": s.Key(chat), "id": id, "time": t, "body": body, "author": author}
			if peer != "" {
				m["key"] = displayKey
			}
			var extra map[string]any
			if op == "messages" || resolve != nil {
				if json.Unmarshal(raw, &extra) != nil {
					return nil, errors.New("CORRUPT_HISTORY")
				}
			}
			if name := str(alias); name != "" {
				title = name
			} else if resolve != nil && s.source != "MAX" {
				title = resolve(chat, title)
			}
			if resolve != nil {
				if s.source == "MAX" {
					// MAX chat IDs and user IDs belong to different namespaces.
					// Older messages stored the sender ID as the only author.
					sender := str(extra["_sender"])
					if sender == "" {
						if id, err := strconv.ParseInt(author, 10, 64); err == nil && id > 0 {
							sender = author
						}
					}
					if sender != "" && author != "Вы" {
						m["author"] = resolve(sender, author)
					}
				} else if strings.HasSuffix(chat, "@g.us") {
					m["author"] = resolve(str(extra["_sender"]), author)
				} else if title != "Без имени" && !strings.HasPrefix(title, "Участник · ") {
					m["author"] = title
				} else {
					m["author"] = resolve(chat, author)
				}
			}
			if s.source == "WhatsApp" && extra["_own"] == true {
				m["author"] = "Вы"
			}
			if op == "search" {
				m["account"] = s.slot
				m["source"] = s.source
				m["title"] = title
			} else {
				if s.source == "Telegram" {
					m["outgoing"] = extra["outgoing"] == true || extra["_own"] == true
					if m["outgoing"] == true {
						switch state := str(extra["delivery"]); state {
						case "accepted", "pending", "failed", "read":
							m["delivery"] = state
						}
					}
				}
				if extra["_own"] == true {
					switch state := str(extra["_delivery"]); state {
					case "accepted", "delivered_some", "delivered", "read_some", "read":
						m["delivery"] = state
					}
				}
				m["cursor"] = map[string]any{"t": t, "row": seq}
				m["reply"] = extra["reply"]
				if extra["forwarded"] == true {
					m["forwarded"] = true
				}
				for _, k := range []string{"files", "reactions"} {
					v, _ := extra[k].([]any)
					if v == nil {
						v = []any{}
					}
					m[k] = v
				}
				if extra["quote"] != nil {
					if quote, ok := extra["quote"].(map[string]any); ok && resolve != nil {
						a := str(quote["author"])
						quote["author"] = resolve(a, a)
					}
					m["quote"] = extra["quote"]
				}
				if kind := str(in["fileKind"]); kind != "" {
					matched := false
					for _, f := range m["files"].([]any) {
						obj, _ := f.(map[string]any)
						if kind == "any" || obj["kind"] == kind {
							matched = true
							break
						}
					}
					if !matched {
						continue
					}
				}
			}
			result = append(result, m)
			if int64(len(result)) == take {
				break
			}
		}
		return result, rows.Err()
	}
	return nil, fmt.Errorf("UNSUPPORTED_OPERATION")
}

func (s *Store) Delete(chatID, id string) error {
	if chatID == "" || id == "" {
		return invalid
	}
	tx, e := s.db.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if _, e = revokeMessage(tx, chatID, id); e != nil {
		return e
	}
	if e = tx.Commit(); e == nil {
		s.feed.Publish(core.Messages, s.Key(chatID))
	}
	return e
}
