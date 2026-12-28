package leveldb

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/syndtr/goleveldb/leveldb/storage"

	"github.com/omninguyen/lakestore/lake/s3api"
	"github.com/omninguyen/lakestore/lake/s3api/store_test"
)

func openTestStore(t *testing.T, dir string) *store {
	t.Helper()
	s, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s.(*store)
}

func TestStore(t *testing.T) {
	dir := t.TempDir()
	store_test.TestMetadataStore(t, func(t *testing.T) s3api.MetadataStore { return openTestStore(t, dir) })
}

func TestConfiguration(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "store")
	quoted, _ := json.Marshal(dir)
	for _, tt := range []struct {
		section, want string // want is empty if the store must open
	}{
		{`, "leveldb": {"dir": ` + string(quoted) + `}`, ""},
		{`, "leveldb": {"dir": ` + string(quoted) + `, "sync": false}`, "unknown field"},
		{`, "leveldb": {"dir": ""}`, "no dir"},
		{`, "leveldb": null`, "no dir"},
		{``, "no dir"},
	} {
		path := filepath.Join(t.TempDir(), "metadata.json")
		if err := os.WriteFile(path, []byte(`{"store": "leveldb"`+tt.section+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := s3api.OpenMetadataStore(path)
		if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("%q: %v, want %q", tt.section, err, tt.want)
		}
		if err == nil {
			s.Close()
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "CURRENT")); err != nil {
		t.Errorf("the store is not in the configured directory: %v", err)
	}
}

func TestCreateBucketKeepsExisting(t *testing.T) {
	s := openTestStore(t, t.TempDir())
	defer s.Close()
	var values []string
	for range 2 {
		if err := s.CreateBucket(t.Context(), "bkt"); err != nil {
			t.Fatal(err)
		}
		value, err := s.db.Get(bucketKey("bkt"), nil)
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, string(value))
	}
	if values[0] != values[1] {
		t.Errorf("bucket changed from %s to %s", values[0], values[1])
	}
}

func TestStoreOpensOnce(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir)
	if second, err := openStore(dir); err == nil {
		second.Close()
		t.Error("the store was opened twice")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	openTestStore(t, dir).Close()
}

// failingStorage fails to sync the journal once when fail is set.
type failingStorage struct {
	storage.Storage
	fail *bool
}

type failingJournal struct {
	storage.Writer
	fail *bool
}

func (s failingStorage) Create(fd storage.FileDesc) (storage.Writer, error) {
	w, err := s.Storage.Create(fd)
	if err != nil || fd.Type != storage.TypeJournal {
		return w, err
	}
	return failingJournal{w, s.fail}, nil
}

func (w failingJournal) Sync() error {
	if *w.fail {
		*w.fail = false
		return errors.New("disk failed")
	}
	return w.Writer.Sync()
}

// Whatever was reported as written must be there after a restart, also if the
// disk failed in between.
func TestStoreAfterFailedSync(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	files, err := storage.OpenFile(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	fail := false
	s, err := newStore(failingStorage{files, &fail})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	object := store_test.NewObject("")
	written := []string{"before"}
	if err := s.PutObject(ctx, "bkt", "before", object); err != nil {
		t.Fatal(err)
	}
	fail = true
	if err := s.PutObject(ctx, "bkt", "during", object); err == nil {
		t.Error("a write that was not synced succeeded")
	}
	for i := range 3 {
		key := fmt.Sprint("after", i)
		if s.PutObject(ctx, "bkt", key, object) == nil {
			written = append(written, key)
		}
	}
	if _, err := s.GetObject(ctx, "bkt", "before"); err != nil {
		t.Errorf("reading after the failure: %v", err)
	}
	s.Close()

	s = openTestStore(t, dir)
	defer s.Close()
	for _, key := range written {
		if _, err := s.GetObject(ctx, "bkt", key); err != nil {
			t.Errorf("%s was written, but after a restart: %v", key, err)
		}
	}
	if err := s.PutObject(ctx, "bkt", "new", object); err != nil {
		t.Errorf("writing after a restart: %v", err)
	}
}
