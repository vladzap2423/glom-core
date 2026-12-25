package history

import (
	"errors"

	"github.com/vladzap2423/pingvela-core/core"
)

// Signal lets a provider with its own native history use the same cursor as
// the local outbox without mirroring every conversation in a second database.
func (s *Store) Signal(kind core.Kind, chat string) {
	key := ""
	if chat != "" {
		key = s.Key(chat)
	}
	s.feed.Publish(kind, key)
}

// BindOwner prevents dispatching an old profile's pending messages after a
// different user signs into the underlying native database. Fail closed.
func (s *Store) BindOwner(id string) error {
	if id == "" {
		return invalid
	}
	if _, err := s.db.Exec("create table if not exists native_owner(singleton integer primary key check(singleton=1),owner text not null)"); err != nil {
		return err
	}
	if _, err := s.db.Exec("insert or ignore into native_owner values(1,?)", id); err != nil {
		return err
	}
	var owner string
	if err := s.db.QueryRow("select owner from native_owner where singleton=1").Scan(&owner); err != nil {
		return err
	}
	if owner != id {
		return errors.New("ACCOUNT_CHANGED")
	}
	return nil
}
