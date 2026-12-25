// Package sqlfile builds local file URIs for SQLCipher.
package sqlfile

import (
	"net/url"
	"path/filepath"
)

// URL takes an absolute path. In file://C:/..., SQLite parses the drive as
// a remote authority. Put it in the path instead, before URL escaping.
func URL(filename string) url.URL { return fromSlashPath(filepath.ToSlash(filename)) }

func fromSlashPath(p string) url.URL {
	if len(p) >= 3 && p[1] == ':' && p[2] == '/' {
		p = "/" + p
	}
	return url.URL{Scheme: "file", Path: p}
}
