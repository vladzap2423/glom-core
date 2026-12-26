package telegram

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/mediacache"
)

var errStorage = errors.New("STORAGE_ERROR")

// TDLib expects real files during generation and download. Keep its temporary
// workspace separate from the encrypted cache and from pre-existing libraries.
// Only a marked directory under a locked Direct profile belongs to this code.
const workDir = ".pv-td-work-v1"
const ownerMarker = ".pingvela-transient"

type localCache struct {
	*mediacache.Cache
	files  [16]sync.Mutex
	mirror sync.Mutex
}

func (c *Client) prepareCache(key []byte) error {
	dir := filepath.Join(c.dir, workDir)
	marker := filepath.Join(dir, ownerMarker)
	if info, e := os.Lstat(dir); e == nil {
		if !info.IsDir() {
			return errStorage
		}
		mark, err := os.Lstat(marker)
		if err != nil || !mark.Mode().IsRegular() || mark.Size() != 0 {
			return errStorage
		}
		if os.RemoveAll(dir) != nil {
			return errStorage
		}
	} else if !os.IsNotExist(e) {
		return errStorage
	}
	if os.Mkdir(dir, 0700) != nil {
		return errStorage
	}
	if os.WriteFile(marker, nil, 0600) != nil {
		_ = os.Remove(dir)
		return errStorage
	}
	c.files = dir
	c.cache = &localCache{Cache: mediacache.New(c.dir, c.scope.Slot, source, key)}
	return nil
}

func (c *Client) StreamOwner(ctx context.Context) (string, error) {
	if !c.authorized() {
		return "", unauthorized
	}
	me, err := c.td.Do(ctx, "getMe", nil)
	if err != nil {
		return "", err
	}
	id := integer(me["id"])
	if id <= 0 || !c.authorized() {
		return "", unauthorized
	}
	owner := dec(id)
	if err = c.store.BindOwner(owner); err != nil {
		return "", err
	}
	return owner, nil
}

// unique_id is stable across TDLib restarts. A local file ID alone can be
// recycled, so don't use it as a long-lived media identity.
func fingerprint(file obj) string {
	stable := str(object(file["remote"])["unique_id"])
	if stable == "" {
		stable = str(object(file["remote"])["id"])
	}
	if stable == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(stable))
	return hex.EncodeToString(sum[:])
}
func (c *Client) StreamRevision(ctx context.Context, in obj) (string, error) {
	id, chat, err := c.mediaChat(ctx, in)
	if err != nil {
		return "", err
	}
	file, err := c.mediaReference(ctx, in, id, chat, false)
	if err != nil {
		return "", err
	}
	return fingerprint(file), nil
}

// TDLib exposes short-lived content and the regular chat auto-delete
// timer separately. Neither kind belongs in a permanent projection.
func expiring(m obj, field string) bool {
	if n, ok := m[field].(float64); ok {
		return n > 0
	}
	return integer(m[field]) > 0
}
func canArchive(room, m obj) bool {
	return visible(m) && !expiring(m, "self_destruct_in") && !expiring(m, "auto_delete_in") && m["sending_state"] == nil && room["has_protected_content"] != true && m["is_content_protected"] != true && m["can_be_saved"] != false && object(m["content"])["self_destruct_type"] == nil
}

// Keep just the SDK projection, never token-bearing TDLib objects, local
// paths or links. History owns archive cursors, independent of TDLib IDs.
func (c *Client) mirrorRows(room obj, messages, rows []obj) error {
	if c.cache == nil {
		return nil
	}
	chat := dec(integer(room["id"]))
	c.cache.mirror.Lock()
	defer c.cache.mirror.Unlock()
	if !c.authorized() {
		return unauthorized
	}
	if room["has_protected_content"] == true {
		return c.forgetRows(chat, "")
	}
	if err := c.store.Chat(chat, str(c.chatRow(room)["title"]), int(integer(room["unread_count"]))); err != nil {
		return errStorage
	}
	byID := make(map[string]obj, len(messages))
	for _, msg := range messages {
		byID[dec(integer(msg["id"]))] = msg
	}
	var page []obj
	// For equal timestamps insert older messages first.
	for i := len(rows) - 1; i >= 0; i-- {
		r := rows[i]
		id := str(r["id"])
		m := byID[id]
		if integer(m["chat_id"]) != integer(room["id"]) {
			continue
		}
		if !canArchive(room, m) {
			if m["sending_state"] == nil {
				c.removeCached(chat, id)
				page = append(page, obj{"id": id, "_removed": true})
			}
			continue
		}
		entry := obj{}
		for _, k := range []string{"id", "time", "author", "body", "files", "reactions", "reply", "outgoing", "forwarded", "delivery"} {
			if v, ok := r[k]; ok {
				entry[k] = v
			}
		}
		if file, _ := mediaInfo(object(m["content"])); file != nil {
			if token := fingerprint(file); token != "" {
				entry["_tgMedia"] = token
			}
		}
		page = append(page, entry)
	}
	if err := c.store.PutPage(chat, page); err != nil {
		return errStorage
	}
	return nil
}

func (c *Client) removeCached(chat, id string) {
	row, err := c.store.Get(chat, id)
	if token := str(row["_tgMedia"]); err == nil && token != "" {
		_ = c.cache.Remove(chat, id, token)
	}
}

func (c *Client) cleanWorkspace() error {
	info, err := os.Lstat(c.files)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil || !info.IsDir() || c.files != filepath.Join(c.dir, workDir) {
		return errStorage
	}
	mark, err := os.Lstat(filepath.Join(c.files, ownerMarker))
	if err != nil || !mark.Mode().IsRegular() || mark.Size() != 0 {
		return errStorage
	}
	if os.RemoveAll(c.files) != nil {
		return errStorage
	}
	return nil
}

func (c *Client) forgetRows(chat, id string) error {
	refs, err := c.store.ForgetTelegramRows(chat, id)
	if err != nil {
		return errStorage
	}
	for mid, token := range refs {
		if c.cache.Remove(chat, mid, token) != nil {
			return errStorage
		}
	}
	return nil
}
func (c *Client) invalidate(chatID int64, event obj) {
	c.cache.mirror.Lock()
	defer c.cache.mirror.Unlock()
	chat := dec(chatID)
	switch typ(event) {
	case "updateChatHasProtectedContent":
		if event["has_protected_content"] == true {
			_ = c.forgetRows(chat, "")
		}
	case "updateMessageContent":
		if id := integer(event["message_id"]); id > 0 {
			_ = c.forgetRows(chat, dec(id))
		}
	case "updateDeleteMessages":
		if event["is_permanent"] != true {
			return
		}
		for _, v := range list(event["message_ids"]) {
			if n := integer(v); n > 0 {
				id := dec(n)
				c.removeCached(chat, id)
				_ = c.store.Delete(chat, id)
			}
		}
	}
}

func (c *Client) projectPage(ctx context.Context, rows []obj, rooms map[int64]obj, room obj) (any, error) {
	projected := c.rows(ctx, rows, rooms, false)
	if err := c.mirrorRows(room, rows, projected); err != nil {
		return nil, err
	}
	return projected, nil
}

func (c *Client) nativeCleanup(fileID int64, path string) {
	if c.cache == nil {
		return
	}
	// Ask TDLib to forget its local handle even when the file is no longer
	// available. Never unlink a caller-supplied path or an original document.
	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
	defer cancel()
	_, _ = c.td.Do(ctx, "deleteFile", obj{"file_id": fileID})
	rel, err := filepath.Rel(c.files, path)
	if err != nil || !filepath.IsLocal(rel) || rel == "." || rel == ownerMarker {
		return
	}
	root, err := os.OpenRoot(c.files)
	if err != nil {
		return
	}
	defer root.Close()
	if fi, e := root.Lstat(rel); e == nil && fi.Mode().IsRegular() {
		_ = root.Remove(rel)
	}
}

func (c *Client) rememberMedia(ctx context.Context, room obj, in obj, avatar bool, file obj, dst core.StreamFile, hit bool) error {
	if c.cache == nil {
		return nil
	}
	chat, id := dec(integer(room["id"])), str(in["id"])
	if avatar {
		id = "avatar"
	}
	token := fingerprint(file)
	if !avatar {
		mid, err := parseID(id)
		if err != nil {
			return err
		}
		msg, err := c.td.Do(ctx, "getMessage", obj{"chat_id": integer(room["id"]), "message_id": mid})
		if err != nil {
			return err
		}
		current, _ := mediaInfo(object(msg["content"]))
		if integer(msg["chat_id"]) != integer(room["id"]) || integer(msg["id"]) != mid || integer(current["id"]) != integer(file["id"]) {
			return notFound
		}
		if expiring(msg, "auto_delete_in") && token == "" && visible(msg) && !expiring(msg, "self_destruct_in") &&
			msg["can_be_saved"] != false && msg["is_content_protected"] != true && room["has_protected_content"] != true {
			// The caller can play this file, but the SDK must not retain it.
			c.cache.mirror.Lock()
			defer c.cache.mirror.Unlock()
			return c.forgetRows(chat, id)
		}
		if !canArchive(room, msg) || fingerprint(current) != token {
			return notFound
		}
		rows := c.rows(ctx, []obj{msg}, map[int64]obj{integer(room["id"]): room}, false)
		if err = c.mirrorRows(room, []obj{msg}, rows); err != nil {
			return err
		}
	}
	info, err := dst.Stat()
	if err != nil {
		return err
	}
	c.cache.mirror.Lock()
	defer c.cache.mirror.Unlock()
	if !c.authorized() {
		return unauthorized
	}
	if !avatar {
		current, err := c.store.Get(chat, id)
		if err != nil || str(current["_tgMedia"]) != token {
			return notFound
		}
	}
	if token == "" || hit {
		return nil
	}
	if err = c.cache.WriteStream(ctx, dst, info.Size(), chat, id, token); err != nil {
		return errStorage
	}
	return nil
}
