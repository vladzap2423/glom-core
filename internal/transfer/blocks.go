package transfer

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/vladzap2423/pingvela-core/core"
)

// Publish the immutable ciphertext first. SQLCipher then atomically selects
// its exact generation and the new offset. Never overwrite bytes still named
// by an earlier transaction. An interrupted commit can leave an orphan only.
const blockDirectory = ".pv-transfer-v1"

type journal struct {
	db     *sql.DB
	root   *os.Root
	cipher cipher.AEAD
}

func openBlocks(db *sql.DB, dir string, scope core.Scope, key []byte) (*journal, error) {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pingvela/transfer-blocks/v1/" + scope.Source + "/" + scope.Slot))
	derived := mac.Sum(nil)
	defer clear(derived)
	block, err := aes.NewCipher(derived)
	if err != nil {
		return nil, storage
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, storage
	}
	path := filepath.Join(dir, blockDirectory)
	if err = os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
		return nil, storage
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() {
		return nil, storage
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, storage
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(info, opened) {
		root.Close()
		return nil, storage
	}
	d := &journal{db: db, root: root, cipher: aead}
	if err = d.collectOrphans(); err != nil {
		root.Close()
		return nil, err
	}
	return d, nil
}

func (d *journal) close() error { return errors.Join(d.db.Close(), d.root.Close()) }

func blockName(name string) bool {
	if len(name) != 36 || name[32:] != ".pvb" {
		return false
	}
	_, err := hex.DecodeString(name[:32])
	return err == nil
}

// Called under the profile lock before any writer is started.
func (d *journal) collectOrphans() error {
	rows, err := d.db.Query("SELECT ref FROM pieces")
	if err != nil {
		return storage
	}
	defer rows.Close()
	keep := map[string]bool{}
	for rows.Next() {
		var ref string
		if rows.Scan(&ref) != nil || !blockName(ref) {
			return storage
		}
		keep[ref] = true
	}
	if rows.Err() != nil {
		return storage
	}
	dir, err := d.root.Open(".")
	if err != nil {
		return storage
	}
	defer dir.Close()
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return storage
	}
	for _, f := range entries {
		if name := f.Name(); blockName(name) && !keep[name] && f.Type().IsRegular() {
			if err = d.root.Remove(name); err != nil {
				return storage
			}
		}
	}
	return nil
}

func blockAAD(id string, part int64, ref string) []byte {
	return fmt.Appendf(nil, "%q/%d/%s", id, part, ref)
}

func (d *journal) writePart(id string, part int64, data []byte) (string, error) {
	var name [16]byte
	rand.Read(name[:])
	ref := hex.EncodeToString(name[:]) + ".pvb"
	f, err := d.root.OpenFile(ref, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", storage
	}
	sealed := d.cipher.Seal(nil, nil, data, blockAAD(id, part, ref))
	n, err := f.Write(sealed)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err != nil || e != nil || n != len(sealed) {
		_ = d.root.Remove(ref)
		return "", storage
	}
	return ref, nil
}

func (d *journal) readPart(id string, part int64, ref string) ([]byte, error) {
	if !blockName(ref) {
		return nil, storage
	}
	info, err := d.root.Lstat(ref)
	if err != nil || !info.Mode().IsRegular() || info.Size() <= int64(d.cipher.Overhead()) || info.Size() > int64(core.ChunkSize+d.cipher.Overhead()) {
		return nil, storage
	}
	f, err := d.root.Open(ref)
	if err != nil {
		return nil, storage
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) || opened.Size() != info.Size() {
		return nil, storage
	}
	buf := make([]byte, info.Size())
	if _, err = io.ReadFull(f, buf); err != nil {
		return nil, storage
	}
	data, err := d.cipher.Open(buf[:0], nil, buf, blockAAD(id, part, ref))
	if err != nil {
		return nil, storage
	}
	return data, nil
}

// Unlink old blocks only after commit. If an OS handle is still open, the
// next exclusive open reclaims the now unreachable ciphertext.
func (d *journal) discard(refs []string) {
	for _, ref := range refs {
		if blockName(ref) {
			_ = d.root.Remove(ref)
		}
	}
}

func unlinkParts(tx *sql.Tx, id string) ([]string, error) {
	rows, err := tx.Query("SELECT ref FROM pieces WHERE job=?", id)
	if err != nil {
		return nil, storage
	}
	defer rows.Close()
	var refs []string
	for rows.Next() {
		var ref string
		if rows.Scan(&ref) != nil || !blockName(ref) {
			return nil, storage
		}
		refs = append(refs, ref)
	}
	if rows.Err() != nil {
		return nil, storage
	}
	if _, err = tx.Exec("DELETE FROM pieces WHERE job=?", id); err != nil {
		return nil, storage
	}
	return refs, nil
}
