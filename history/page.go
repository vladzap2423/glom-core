package history

import (
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/vladzap2423/pingvela-core/core"
)

// PutPage commits a single page of historical messages without incrementing
// unread counts. A tombstone (_removed=true) only needs a message ID.
func (s *Store) PutPage(chat string, messages []map[string]any) error {
	if chat == "" {
		return invalid
	}
	if len(messages) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var stmt *sql.Stmt
	changed := false
	for _, m := range messages {
		id := str(m["id"])
		if id == "" {
			return invalid
		}
		var result sql.Result
		if m["_removed"] == true {
			result, err = revokeMessage(tx, chat, id)
		} else {
			t := number(m["time"], -1)
			if t < 0 {
				return invalid
			}
			raw, e := json.Marshal(m)
			if e != nil {
				return e
			}
			if stmt == nil {
				if _, err = tx.Exec("insert or ignore into chats(id,title) values(?,'')", chat); err != nil {
					return err
				}
				stmt, err = tx.Prepare(upsertMessage)
				if err != nil {
					return err
				}
				defer stmt.Close()
			}
			body := str(m["body"])
			result, err = stmt.Exec(chat, id, t, str(m["author"]), body, strings.ToLower(body), raw)
		}
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n > 0 {
			changed = true
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if changed {
		s.feed.Publish(core.Messages, s.Key(chat))
	}
	return nil
}

func revokeMessage(tx *sql.Tx, chat, id string) (sql.Result, error) {
	if _, err := tx.Exec("insert or ignore into revoked values(?,?)", chat, id); err != nil {
		return nil, err
	}
	return tx.Exec("delete from messages where chat=? and id=?", chat, id)
}
