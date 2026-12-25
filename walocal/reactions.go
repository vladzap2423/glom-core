package walocal

import (
	"database/sql"
	"errors"
	"sort"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func (c *Client) ownJID() types.JID {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.own.ToNonAD()
}

func reactionTime(millis int64, fallback time.Time) int64 {
	if millis > 0 && millis <= 9_007_199_254_740_991 {
		return millis
	}
	return fallback.UnixMilli()
}

func setReaction(state map[string]any, actor types.JID, emoji string, millis int64) bool {
	if actor.User == "" || (actor.Server != types.DefaultUserServer && actor.Server != types.HiddenUserServer) ||
		len(emoji) > 128 || millis <= 0 {
		return false
	}
	key := actor.String()
	old, _ := state[key].(map[string]any)
	oldTime, _ := old["time"].(float64)
	// Retain removals so a delayed sync cannot reintroduce an older reaction.
	if millis < int64(oldTime) || (millis == int64(oldTime) && (str(old["emoji"]) == "" || str(old["emoji"]) == emoji)) {
		return false
	}
	state[key] = map[string]any{"emoji": emoji, "time": float64(millis)}
	return true
}

func reactionCounts(state map[string]any) []map[string]any {
	counts := make(map[string]int)
	for _, entry := range state {
		reaction, _ := entry.(map[string]any)
		if emoji := str(reaction["emoji"]); emoji != "" {
			counts[emoji]++
		}
	}
	keys := make([]string, 0, len(counts))
	for emoji := range counts {
		keys = append(keys, emoji)
	}
	sort.Strings(keys)
	counted := make([]map[string]any, 0, len(keys))
	for _, emoji := range keys {
		counted = append(counted, map[string]any{"emoji": emoji, "count": counts[emoji]})
	}
	return counted
}

func (c *Client) applyReactionLocked(chat types.JID, id string, actor types.JID, emoji string, millis int64) error {
	if id == "" || len(id) > 512 {
		return nil
	}
	item, err := c.history.Get(chat.String(), id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	state, _ := item["_reactionState"].(map[string]any)
	if state == nil {
		state = map[string]any{}
	}
	if !setReaction(state, actor, emoji, millis) {
		return nil
	}
	item["_reactionState"], item["reactions"] = state, reactionCounts(state)
	return c.history.Put(chat.String(), item)
}
