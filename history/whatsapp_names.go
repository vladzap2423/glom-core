package history

// WhatsAppNames snapshots private chat labels before a messages/search cursor
// opens. Resolving a group author inside that cursor must not re-enter SQLite
// because each SQLCipher store has a single connection.
func (s *Store) WhatsAppNames() (aliases, titles map[string]string) {
	aliases, titles = map[string]string{}, map[string]string{}
	if s.source != "WhatsApp" {
		return
	}
	rows, err := s.db.Query("select c.id,c.title,coalesce(n.name,'') from chats c left join local_names n on n.chat=c.id where c.id like '%@lid' or c.id like '%@s.whatsapp.net'")
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var id, title, alias string
		if rows.Scan(&id, &title, &alias) != nil {
			break
		}
		if alias != "" {
			aliases[id] = alias
		}
		if title != "" {
			titles[id] = title
		}
	}
	return
}
