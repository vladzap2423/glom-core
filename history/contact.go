package history

import (
	"strings"

	"github.com/vladzap2423/pingvela-core/core"
)

// OpenContact records a private chat and its optional local alias atomically.
// Opening a contact must never reset an existing unread counter, draft or alias.
func (s *Store) OpenContact(chat, title, alias string) error {
	if chat == "" || title == "" {
		return invalid
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.Exec("insert into chats(id,title,folded_title,unread) values(?,?,?,0) on conflict(id) do update set title=excluded.title,folded_title=excluded.folded_title where chats.title='' or chats.title=chats.id", chat, title, strings.ToLower(title))
	if err != nil {
		return err
	}
	if alias != "" {
		if _, err = tx.Exec("insert or replace into local_names(chat,name) values(?,?)", chat, alias); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err == nil {
		s.feed.Publish(core.Chat, s.Key(chat))
	}
	return err
}
