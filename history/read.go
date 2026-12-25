package history

import (
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/vladzap2423/pingvela-core/core"
)

// ReadTargets snapshots the incoming tail of a WhatsApp chat. Keep only the
// routing information, never the serialized messages, while sending receipts.
func (s *Store) ReadTargets(chat string, last any) (map[string][]string, int, error) {
	rows, err := s.db.Query("select c.unread,m.id,m.payload from chats c left join messages m on m.chat=c.id where c.id=? order by m.t desc,m.seq desc", chat)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	senders := make(map[string][]string)
	count, remaining := -1, 0
	for rows.Next() {
		var unread int
		var id sql.NullString
		var payload []byte
		if err := rows.Scan(&unread, &id, &payload); err != nil {
			return nil, 0, err
		}
		if count < 0 {
			count, remaining = unread, unread
			if (id.Valid && last != id.String) || (!id.Valid && last != nil) {
				return nil, 0, errors.New("CHANGED_CHAT")
			}
			if !id.Valid {
				break
			}
		}
		var item struct {
			Own    bool   `json:"_own"`
			Sender string `json:"_sender"`
		}
		if err := json.Unmarshal(payload, &item); err != nil {
			return nil, 0, err
		}
		if !item.Own {
			senders[item.Sender] = append(senders[item.Sender], id.String)
			remaining--
		}
		// A caller may explicitly mark the last message even with no badge.
		if remaining <= 0 {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if count < 0 {
		return nil, 0, errors.New("CHANGED_CHAT")
	}
	return senders, count, nil
}

// ConfirmRead also compares the count because a newly delivered message may
// sort before the displayed last message (e.g. same timestamp across devices).
func (s *Store) ConfirmRead(chat string, last any, count int) (any, error) {
	r, e := s.db.Exec("update chats set unread=0 where id=? and unread=? and (select id from messages where chat=? order by t desc,seq desc limit 1) is ?", chat, count, chat, last)
	if e != nil {
		return nil, e
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return nil, errors.New("CHANGED_CHAT")
	}
	if count > 0 {
		s.feed.Publish(core.Read, s.Key(chat))
	}
	return map[string]any{"ok": true}, nil
}

// ReadHead validates the exact displayed message without decoding its attachments.
func (s *Store) ReadHead(chat, last string) (int, error) {
	var count int
	err := s.db.QueryRow("select unread from chats where id=? and (select id from messages where chat=? order by t desc,seq desc limit 1)=?", chat, chat, last).Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errors.New("CHANGED_CHAT")
	}
	return count, err
}
