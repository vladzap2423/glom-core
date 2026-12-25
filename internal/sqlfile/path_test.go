package sqlfile

import (
	"net/url"
	"testing"
)

func TestDatabasePathHasNoAuthority(t *testing.T) {
	for path, want := range map[string]string{
		"C:/Users/Test User/data.db": "file:///C:/Users/Test%20User/data.db",
		"e:/work/a#b%20.db":          "file:///e:/work/a%23b%2520.db",
		"/Users/test/app.db":         "file:///Users/test/app.db",
		"C:/И/Б.db":                  "file:///C:/%D0%98/%D0%91.db",
	} {
		got := fromSlashPath(path)
		if got.String() != want {
			t.Errorf("%q => %q, want %q", path, got.String(), want)
		}
		p, err := url.Parse(got.String())
		if err != nil || p.Host != "" || p.RawQuery != "" || p.Fragment != "" {
			t.Errorf("path was reinterpreted: %q", path)
		}
	}
}
