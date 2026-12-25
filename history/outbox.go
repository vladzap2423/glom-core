package history

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

const outboxSchema = `
 create table if not exists outbox (
  seq integer primary key autoincrement,
  request_id text unique not null,
  chat text not null references chats(id) on delete cascade,
  body text not null, reply text not null,
  state text not null check(state in ('queued','sending','sent','uncertain','cancelled')),
  created_at integer not null, updated_at integer not null,
  message_id text not null default ''
 );
 create index if not exists outbox_state on outbox(state,seq);`

const selectQueue = `select seq,request_id,chat,body,reply,state,created_at,updated_at,message_id from outbox`

type queueRow struct {
	core.OutgoingText
	seq, created, updated int64
	state, messageID      string
}

func readQueue(row interface{ Scan(...any) error }) (q queueRow, err error) {
	err = row.Scan(&q.seq, &q.ID, &q.Chat, &q.Text, &q.Reply, &q.state, &q.created, &q.updated, &q.messageID)
	return
}

func (q queueRow) item(s *Store) map[string]any {
	item := map[string]any{"requestId": q.ID, "key": s.Key(q.Chat), "text": q.Text, "state": q.state,
		"createdAt": q.created, "updatedAt": q.updated}
	if q.Reply != "" {
		item["reply"] = q.Reply
	}
	if q.messageID != "" {
		item["messageId"] = q.messageID
	}
	return item
}

var errQueueState = errors.New("OUTBOX_STATE_CONFLICT")
var errQueueMissing = errors.New("OUTBOX_NOT_FOUND")

func (s *Store) Outbox(op string, in map[string]any) (any, error) {
	if op == "outbox" {
		// An empty input retains compatibility with the SDK's full list.
		// Direct clients can keep memory bounded even in a long-lived profile.
		var after, take int64 = 0, -1
		if in["take"] != nil {
			take = number(in["take"], 0)
			if take < 1 || take > 500 {
				return nil, invalid
			}
		}
		if in["afterRequestId"] != nil {
			id := str(in["afterRequestId"])
			if !core.ValidRequestID(id) {
				return nil, invalid
			}
			err := s.db.QueryRow("select seq from outbox where request_id=?", id).Scan(&after)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, errQueueMissing
			}
			if err != nil {
				return nil, err
			}
		}
		rows, err := s.db.Query(selectQueue+" where seq>? order by seq limit ?", after, take)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		list := make([]map[string]any, 0)
		for rows.Next() {
			q, err := readQueue(rows)
			if err != nil {
				return nil, err
			}
			list = append(list, q.item(s))
		}
		return list, rows.Err()
	}
	id := str(in["requestId"])
	if !core.ValidRequestID(id) {
		return nil, invalid
	}
	var req core.OutgoingText
	var from, to string
	var err error
	if op == "enqueue" {
		req, err = s.scope().Outgoing(in)
	} else {
		from, to, err = core.QueueTransition(op, in)
	}
	if err != nil {
		return nil, err
	}

	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	now := time.Now().UnixMilli()
	q, err := readQueue(tx.QueryRow(selectQueue+" where request_id=?", id))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if op == "enqueue" {
		if err == nil {
			if q.OutgoingText != req {
				return nil, errors.New("OUTBOX_ID_CONFLICT")
			}
			return q.item(s), nil
		}
		// Validate a new request in the same transaction as its insertion.
		// Retrying an existing request still works if a quoted message vanished.
		res, e := tx.Exec(`insert into outbox(request_id,chat,body,reply,state,created_at,updated_at)
			select ?,id,?,?,'queued',?,? from chats where id=? and
			(?='' or exists(select 1 from messages where chat=chats.id and id=?))`,
			id, req.Text, req.Reply, now, now, req.Chat, req.Reply, req.Reply)
		if e != nil {
			return nil, e
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return nil, invalid
		}
		q = queueRow{OutgoingText: req, state: "queued", created: now, updated: now}
	} else {
		if err != nil {
			return nil, errQueueMissing
		}
		if q.state != from {
			return nil, errQueueState
		}
		if err := q.move(tx, from, to, ""); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	s.feed.Publish(core.Outbox, s.Key(q.Chat))
	if op == "enqueue" {
		s.WakeOutbox()
	}
	return q.item(s), nil
}

type executor interface {
	Exec(string, ...any) (sql.Result, error)
}

// seq is never reused, including when a slot is cleared and linked again.
func (q *queueRow) move(db executor, from, to, remoteID string) error {
	now := time.Now().UnixMilli()
	res, err := db.Exec("update outbox set state=?,updated_at=?,message_id=? where seq=? and state=?", to, now, remoteID, q.seq, from)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return errQueueState
	}
	q.state, q.updated, q.messageID = to, now, remoteID
	return nil
}

// DispatchNext is called by a single worker under the provider's session lock.
// Commit the claim BEFORE network I/O. Never hold a database transaction while
// calling the adapter: it writes the accepted message to this same database.
func (s *Store) DispatchNext(send func(map[string]any) (any, error)) (bool, error) {
	q, err := readQueue(s.db.QueryRow(selectQueue + " where state='queued' order by seq limit 1"))
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = q.move(s.db, "queued", "sending", ""); errors.Is(err, errQueueState) {
		return true, nil // Cancellation won the claim. Check the next item.
	} else if err != nil {
		return false, err
	}
	s.feed.Publish(core.Outbox, s.Key(q.Chat))
	result, sendErr := send(q.item(s))
	receipt, _ := result.(map[string]any)
	state, remoteID := "uncertain", ""
	if sendErr == nil && receipt["receipt"] == "accepted" && str(receipt["id"]) != "" {
		state, remoteID = "sent", str(receipt["id"])
	}
	if err := q.move(s.db, "sending", state, remoteID); err != nil {
		return false, err
	}
	s.feed.Publish(core.Outbox, s.Key(q.Chat))
	return true, nil
}

// WakeOutbox coalesces notifications from enqueue and authenticated reconnect.
func (s *Store) WakeOutbox() {
	select {
	case s.wakeOutbox <- struct{}{}:
	default:
	}
}

// RunOutbox sleeps between events. A dispatch step checks connectivity while
// holding the adapter lock. No periodic network probes or retries of sends.
func (s *Store) RunOutbox(ctx context.Context, step func() (bool, error)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wakeOutbox:
		}
		for ctx.Err() == nil {
			more, err := step()
			if err != nil {
				// Retry storage access only. A claimed row is never selected again.
				select {
				case <-ctx.Done():
					return
				case <-time.After(5 * time.Second):
				}
				continue
			}
			if !more {
				break
			}
		}
	}
}
