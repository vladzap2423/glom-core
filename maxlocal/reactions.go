package maxlocal

func reactionName(value any) string {
	if s := text(value); s != "" {
		return s
	}
	return text(object(value)["id"])
}

func reactionRows(info fields) []fields {
	rows := []fields{}
	for _, raw := range list(info["counters"]) {
		counter := object(raw)
		name := reactionName(counter["reaction"])
		if n, ok := number(counter["count"]); ok && n > 0 && name != "" {
			rows = append(rows, fields{"emoji": name, "count": n})
		}
	}
	return rows
}

// A successful send may return only an acknowledgement. In that case adjust
// just our own entry until the next authoritative history snapshot.
func (c *Client) saveReaction(chat, id, emoji string, result fields) (fields, error) {
	item, err := c.history.Get(chat, id)
	if err != nil {
		return nil, err
	}
	info := object(result["reactionInfo"])
	if info == nil {
		info = object(object(result["message"])["reactionInfo"])
	}
	if info == nil {
		info = result
	}
	rows := reactionRows(info)
	if _, ok := info["counters"].([]any); !ok {
		previous := text(item["_myReaction"])
		found := false
		for _, raw := range list(item["reactions"]) {
			row := object(raw)
			name := text(row["emoji"])
			count, _ := number(row["count"])
			if name == previous {
				count--
			}
			if name == emoji {
				count++
				found = true
			}
			if count > 0 {
				rows = append(rows, fields{"emoji": name, "count": count})
			}
		}
		if !found {
			rows = append(rows, fields{"emoji": emoji, "count": 1})
		}
	}
	item["reactions"] = rows
	item["_myReaction"] = emoji
	if err := c.history.Put(chat, item); err != nil {
		return nil, err
	}
	return fields{"note": "MAX принял команду", "reactions": rows}, nil
}
