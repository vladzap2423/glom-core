package history

import "encoding/json"

// ForgetTelegramRows invalidates a projection without tombstoning it. Only a
// permanent deletion is a tombstone: an edited message may be fetched again.
// Empty id invalidates all messages and the title of a protected chat.
func (s *Store) ForgetTelegramRows(chat, id string) (map[string]string, error) {
	if chat == "" {
		return nil, invalid
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.Query("SELECT id,payload FROM messages WHERE chat=? AND (?='' OR id=?)", chat, id, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	refs := map[string]string{}
	for rows.Next() {
		var mid string
		var data []byte
		if err = rows.Scan(&mid, &data); err != nil {
			return nil, err
		}
		var row struct {
			Token string `json:"_tgMedia"`
		}
		if err = json.Unmarshal(data, &row); err != nil {
			return nil, err
		}
		if row.Token != "" {
			refs[mid] = row.Token
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if id == "" {
		_, err = tx.Exec("DELETE FROM chats WHERE id=?", chat)
	} else {
		_, err = tx.Exec("DELETE FROM messages WHERE chat=? AND id=?", chat, id)
	}
	if err != nil {
		return nil, err
	}
	return refs, tx.Commit()
}
