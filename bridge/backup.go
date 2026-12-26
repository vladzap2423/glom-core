package bridge

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"github.com/vladzap2423/pingvela-core/internal/mediacache"
	"github.com/vladzap2423/pingvela-core/internal/sqlfile"
	"strings"

	"github.com/google/uuid"
)

const backupMagic = "PVMB1"
const backupChunk = 64 << 10
const maxBackupFiles = 100_000

var (
	invalidBackup = errors.New("INVALID_BACKUP")
	backupStorage = errors.New("STORAGE_ERROR")
	backupExists  = errors.New("ALREADY_EXISTS")
)

func backupIdentity(source, slot string) (string, error) {
	u, err := uuid.Parse(slot)
	if err != nil || !strings.EqualFold(slot, u.String()) || (source != "MAX" && source != "WhatsApp" && source != "Telegram") {
		return "", errors.New("INVALID_CONFIG")
	}
	return u.String(), nil
}

func backupPaths(source, dir, slot, file string, key, backupKey []byte, restore bool) (string, string, string, error) {
	slot, err := backupIdentity(source, slot)
	if err != nil || !filepath.IsAbs(dir) || !filepath.IsAbs(file) || len(key) != 32 || len(backupKey) != 32 || hmac.Equal(key, backupKey) {
		return "", "", "", errors.New("INVALID_CONFIG")
	}
	if restore {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", "", "", backupStorage
		}
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return "", "", "", backupStorage
	}
	path := filepath.Join(dir, slot)
	if !restore {
		path, err = filepath.EvalSymlinks(path)
		if err != nil {
			return "", "", "", backupStorage
		}
	}
	base, err := filepath.EvalSymlinks(filepath.Dir(file))
	if err != nil {
		return "", "", "", backupStorage
	}
	file = filepath.Join(base, filepath.Base(file))
	if file == path || strings.HasPrefix(file, path+string(os.PathSeparator)) {
		return "", "", "", errors.New("INVALID_CONFIG")
	}
	return path, slot, file, nil
}

func historyKey(parent []byte, purpose, source, slot string) []byte {
	mac := hmac.New(sha256.New, parent)
	mac.Write([]byte(purpose + source + "/" + slot))
	return mac.Sum(nil)
}

func verifyBackupHistory(path, source, slot string, key []byte, referenced map[string]bool) error {
	// Telegram passes the profile key directly to history.Open.
	profileKey := key
	if source != "Telegram" {
		profileKey = historyKey(key, "pingvela/mobile/v1/", source, slot)
		defer clear(profileKey)
	}
	dbKey := historyKey(profileKey, "pingvela/history/v1/", source, slot)
	defer clear(dbKey)
	u := sqlfile.URL(filepath.Join(path, "messages.db"))
	db, err := sql.Open("sqlite3", u.String()+"?mode=ro&_pragma_key=x'"+hex.EncodeToString(dbKey)+"'")
	if err != nil {
		return invalidBackup
	}
	defer db.Close()
	var version string
	if err := db.QueryRow("PRAGMA cipher_version").Scan(&version); err != nil || version == "" {
		return invalidBackup
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('chats','messages','revoked')").Scan(&count); err != nil || count != 3 {
		return invalidBackup
	}
	var integrity string
	if err := db.QueryRow("PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
		return invalidBackup
	}
	if source == "Telegram" && referenced != nil {
		// Limit memory to names actually present, even on a large profile.
		media := filepath.Join(path, "media")
		info, err := os.Lstat(media)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil || !info.IsDir() {
			return backupStorage
		}
		names, err := os.ReadDir(media)
		if err != nil || len(names) > maxBackupFiles {
			return backupStorage
		}
		for _, name := range names {
			if validBackupName("media/" + name.Name()) {
				referenced[name.Name()] = false
			}
		}
		if len(referenced) == 0 {
			return nil
		}
		cache := mediacache.New(path, slot, source, key)
		rows, err := db.Query("SELECT chat,id,payload FROM messages WHERE instr(payload,'\"_tgMedia\"')>0")
		if err != nil {
			return invalidBackup
		}
		defer rows.Close()
		for rows.Next() {
			var chat, id string
			var raw []byte
			var ref struct {
				Token string `json:"_tgMedia"`
			}
			if rows.Scan(&chat, &id, &raw) != nil || json.Unmarshal(raw, &ref) != nil {
				return invalidBackup
			}
			if ref.Token == "" {
				continue
			}
			name := cache.StreamName(chat, id, ref.Token)
			if _, ok := referenced[name]; ok {
				referenced[name] = true
			}
		}
		if rows.Err() != nil {
			return invalidBackup
		}
	}
	return nil
}

// ExportBackup writes a versioned encrypted history backup for a closed profile.
func ExportBackup(source, dir, slot, file string, key, backupKey []byte) error {
	path, slot, file, err := backupPaths(source, dir, slot, file, key, backupKey, false)
	if err != nil {
		return err
	}
	if _, loaded := openSlots.LoadOrStore(path, true); loaded {
		return errors.New("BUSY")
	}
	defer openSlots.Delete(path)
	lock, err := sqlfile.LockProfile(path)
	if err != nil {
		return err
	}
	defer lock.Close()
	for _, name := range []string{"messages.db", "messages.db-wal", "messages.db-shm"} {
		info, err := os.Lstat(filepath.Join(path, name))
		if errors.Is(err, os.ErrNotExist) && name != "messages.db" {
			continue
		}
		if err != nil || !info.Mode().IsRegular() {
			return backupStorage
		}
	}
	referenced := map[string]bool{}
	if err := verifyBackupHistory(path, source, slot, key, referenced); err != nil {
		return err
	}

	out, err := os.CreateTemp(filepath.Dir(file), ".pingvela-backup-*")
	if err != nil {
		return backupStorage
	}
	defer os.Remove(out.Name())
	defer out.Close()
	var salt [32]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return backupStorage
	}
	if _, err := out.Write(append([]byte(backupMagic), salt[:]...)); err != nil {
		return backupStorage
	}
	stream, err := newBackupStream(backupKey, salt[:], source, slot)
	if err != nil {
		return err
	}
	if err := stream.write(out, 'K', key); err != nil {
		return err
	}
	buffer := make([]byte, backupChunk-1)
	fileCount := 0
	for _, name := range []string{"messages.db", "messages.db-wal", "media"} {
		root := filepath.Join(path, name)
		if err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
			if file == root && name != "messages.db" && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return backupStorage
			}
			if entry.IsDir() {
				if name != "media" || file != root {
					return backupStorage
				}
				return nil
			}
			if name == "media" && strings.HasPrefix(entry.Name(), ".") {
				return nil
			}
			info, err := entry.Info()
			if err != nil || !info.Mode().IsRegular() {
				return backupStorage
			}
			relative, err := filepath.Rel(path, file)
			relative = filepath.ToSlash(relative)
			if err != nil || !validBackupName(relative) {
				return backupStorage
			}
			if source == "Telegram" && name == "media" && !referenced[entry.Name()] {
				return nil
			}
			fileCount++
			if fileCount > maxBackupFiles {
				return backupStorage
			}
			return exportBackupFile(stream, out, file, relative, buffer)
		}); err != nil {
			return err
		}
	}
	if err := stream.write(out, 'E', nil); err != nil {
		return err
	}
	if out.Sync() != nil || out.Close() != nil {
		return backupStorage
	}
	if err := publishBackupExclusive(out.Name(), file); errors.Is(err, os.ErrExist) {
		return backupExists
	} else if err != nil {
		return backupStorage
	}
	return nil
}

func exportBackupFile(stream *backupStream, out io.Writer, file, relative string, buffer []byte) error {
	in, err := os.Open(file)
	if err != nil {
		return backupStorage
	}
	defer in.Close()
	if err := stream.write(out, 'F', []byte(relative)); err != nil {
		return err
	}
	for {
		n, readErr := in.Read(buffer)
		if n > 0 {
			if err := stream.write(out, 'D', buffer[:n]); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			return stream.write(out, 'Z', nil)
		}
		if readErr != nil {
			return backupStorage
		}
	}
}

// RestoreBackup restores history into a new profile directory for the original slot.
func RestoreBackup(source, dir, slot, file string, key, backupKey []byte) error {
	path, slot, file, err := backupPaths(source, dir, slot, file, key, backupKey, true)
	if err != nil {
		return err
	}
	if _, loaded := openSlots.LoadOrStore(path, true); loaded {
		return errors.New("BUSY")
	}
	defer openSlots.Delete(path)
	if _, err := os.Lstat(path); err == nil {
		return backupExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return backupStorage
	}
	stage, err := os.MkdirTemp(filepath.Dir(path), ".pingvela-restore-*")
	if err != nil {
		return backupStorage
	}
	defer os.RemoveAll(stage)
	original, err := readBackup(source, slot, file, backupKey, stage, key)
	if err != nil {
		return err
	}
	defer clear(original)
	if err := verifyBackupHistory(stage, source, slot, key, nil); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(stage, ".restored"), nil, 0600); err != nil {
		return backupStorage
	}
	if err := os.Remove(filepath.Join(stage, "messages.db-shm")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return backupStorage
	}
	if err := publishBackupExclusive(stage, path); errors.Is(err, os.ErrExist) {
		return backupExists
	} else if err != nil {
		return backupStorage
	}
	return nil
}

// BackupProfileKey returns the original profile key after authenticating the backup.
func BackupProfileKey(source, slot, file string, backupKey []byte) ([]byte, error) {
	slot, err := backupIdentity(source, slot)
	if err != nil || !filepath.IsAbs(file) || len(backupKey) != 32 {
		return nil, errors.New("INVALID_CONFIG")
	}
	return readBackup(source, slot, file, backupKey, "", nil)
}

func validBackupName(name string) bool {
	if name == "messages.db" || name == "messages.db-wal" {
		return true
	}
	digest, ok := strings.CutPrefix(name, "media/")
	if !ok || len(digest) != 64 || digest != strings.ToLower(digest) {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

func readBackup(source, slot, file string, backupKey []byte, stage string, expected []byte) ([]byte, error) {
	fileInfo, err := os.Stat(file)
	if err != nil || !fileInfo.Mode().IsRegular() {
		return nil, backupStorage
	}
	in, err := os.Open(file)
	if err != nil {
		return nil, backupStorage
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, backupStorage
	}
	var header [len(backupMagic) + 32]byte
	if _, err := io.ReadFull(in, header[:]); err != nil || string(header[:len(backupMagic)]) != backupMagic {
		return nil, invalidBackup
	}
	stream, err := newBackupStream(backupKey, header[len(backupMagic):], source, slot)
	if err != nil {
		return nil, err
	}
	record, err := stream.read(in)
	if err != nil || len(record) != 33 || record[0] != 'K' || hmac.Equal(record[1:], backupKey) {
		return nil, invalidBackup
	}
	original := bytes.Clone(record[1:])
	clear(record)
	defer clear(original)
	if expected != nil && !hmac.Equal(original, expected) {
		return nil, invalidBackup
	}
	var out *os.File
	defer func() {
		if out != nil {
			out.Close()
		}
	}()
	var current string
	names := make(map[string]bool)
	for {
		record, err := stream.read(in)
		if err != nil {
			return nil, err
		}
		payload := record[1:]
		switch record[0] {
		case 'F':
			name := string(payload)
			if current != "" || !validBackupName(name) || names[name] || len(names) >= maxBackupFiles {
				return nil, invalidBackup
			}
			names[name] = true
			current = name
			if stage != "" {
				target := filepath.Join(stage, name)
				if os.MkdirAll(filepath.Dir(target), 0700) != nil {
					return nil, backupStorage
				}
				out, err = os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
				if err != nil {
					return nil, backupStorage
				}
			}
		case 'D':
			if current == "" || len(payload) == 0 {
				return nil, invalidBackup
			}
			if out != nil {
				if _, err := out.Write(payload); err != nil {
					return nil, backupStorage
				}
			}
		case 'Z':
			if current == "" || len(payload) != 0 {
				return nil, invalidBackup
			}
			current = ""
			if out != nil {
				if out.Sync() != nil || out.Close() != nil {
					return nil, backupStorage
				}
				out = nil
			}
		case 'E':
			if current != "" || len(payload) != 0 || !names["messages.db"] {
				return nil, invalidBackup
			}
			var trailing [1]byte
			if _, err := io.ReadFull(in, trailing[:]); err != io.EOF {
				return nil, invalidBackup
			}
			return bytes.Clone(original), nil
		default:
			return nil, invalidBackup
		}
	}
}

type backupStream struct {
	aead cipher.AEAD
	next uint64
}

func newBackupStream(key, salt []byte, source, slot string) (*backupStream, error) {
	derived, err := hkdf.Key(sha256.New, key, salt, "pingvela/mobile/backup/v1/"+source+"/"+slot, 32)
	if err != nil {
		return nil, invalidBackup
	}
	defer clear(derived)
	block, err := aes.NewCipher(derived)
	if err != nil {
		return nil, invalidBackup
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, invalidBackup
	}
	return &backupStream{aead: aead}, nil
}

func (s *backupStream) nonce() ([12]byte, error) {
	var nonce [12]byte
	// Enforce a per-backup record limit before advancing the nonce.
	if s.next >= 1<<32 {
		return nonce, invalidBackup
	}
	binary.BigEndian.PutUint64(nonce[4:], s.next)
	s.next++
	return nonce, nil
}

func (s *backupStream) write(out io.Writer, kind byte, payload []byte) error {
	nonce, err := s.nonce()
	if err != nil || len(payload) >= backupChunk {
		return invalidBackup
	}
	record := s.aead.Seal(make([]byte, 4), nonce[:], append([]byte{kind}, payload...), nil)
	binary.BigEndian.PutUint32(record, uint32(len(record)-4))
	if _, err := out.Write(record); err != nil {
		return backupStorage
	}
	return nil
}

func (s *backupStream) read(in io.Reader) ([]byte, error) {
	var length [4]byte
	if _, err := io.ReadFull(in, length[:]); err != nil {
		return nil, invalidBackup
	}
	size := int(binary.BigEndian.Uint32(length[:]))
	if size <= s.aead.Overhead() || size > backupChunk+s.aead.Overhead() {
		return nil, invalidBackup
	}
	record := make([]byte, size)
	if _, err := io.ReadFull(in, record); err != nil {
		return nil, invalidBackup
	}
	nonce, err := s.nonce()
	if err != nil {
		return nil, err
	}
	plaintext, err := s.aead.Open(record[:0], nonce[:], record, nil)
	if err != nil {
		return nil, invalidBackup
	}
	return plaintext, nil
}
