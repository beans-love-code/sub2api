package migrations

import (
	"bytes"
	"io/fs"
	"testing"
)

func TestEmbeddedMigrationsContainOnlyNumberedSQL(t *testing.T) {
	entries, err := fs.ReadDir(FS, ".")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("no embedded migrations")
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || name[0] < '0' || name[0] > '9' {
			t.Errorf("non-migration embedded: %s", name)
			continue
		}
		data, err := fs.ReadFile(FS, name)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.IndexByte(data, 0) >= 0 {
			t.Errorf("binary metadata embedded: %s", name)
		}
	}
	if _, err := fs.ReadFile(FS, "001_init.sql"); err != nil {
		t.Fatal(err)
	}
}
