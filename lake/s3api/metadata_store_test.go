package s3api

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb/storage"
)

func openTestStore(t *testing.T, dir string) *MetadataStore {
	t.Helper()
	s, err := OpenMetadataStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testObject(etag string) *ObjectMetadata {
	return &ObjectMetadata{
		Size:         12,
		ETag:         etag,
		LastModified: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Headers:      map[string]string{"Content-Type": "text/plain"},
		UserMetadata: map[string]string{"owner": "ảnh"},
		Chunks:       []Chunk{{"3,01637037d6", 8}, {"4,01637037d7", 4}},
	}
}

func TestMetadataStore(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir)
	for _, bucket := range []string{"bkt", "bkt2"} {
		if err := s.CreateBucket(bucket); err != nil {
			t.Fatal(err)
		}
	}
	// Keys that a file system would treat as the same, or not accept.
	keys := []string{"a/b", "a//b", "a/b/", "/a/b", "a/./b", "ảnh +1.png", "a\nb\x00c", "bkt2/k", "2x", strings.Repeat("k", maxKeyLength)}
	for i, key := range keys {
		if err := s.PutObject("bkt", key, testObject("old")); err != nil {
			t.Fatalf("PutObject(%q): %v", key, err)
		}
		if err := s.PutObject("bkt", key, testObject(fmt.Sprint(i))); err != nil {
			t.Fatalf("PutObject(%q): %v", key, err)
		}
	}
	if err := s.PutObject("bkt", "empty", &ObjectMetadata{ETag: "e"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openTestStore(t, dir)
	defer s.Close()
	for i, key := range keys {
		if got, err := s.GetObject("bkt", key); err != nil || !reflect.DeepEqual(got, testObject(fmt.Sprint(i))) {
			t.Errorf("GetObject(%q) = %+v, %v", key, got, err)
		}
	}
	if got, err := s.GetObject("bkt", "empty"); err != nil || got.Size != 0 || got.ETag != "e" {
		t.Errorf("empty object: %+v, %v", got, err)
	}
	for _, tt := range []struct {
		bucket, key string
		want        error
	}{
		{"bkt", "a", errNoSuchKey},
		{"bkt2", "k", errNoSuchKey},
		{"bkt2", "a/b", errNoSuchKey},
		{"bkt2", "x", errNoSuchKey}, // not "2x" in bkt
		{"other", "a/b", errNoSuchBucket},
	} {
		if got, err := s.GetObject(tt.bucket, tt.key); got != nil || !errors.Is(err, tt.want) {
			t.Errorf("GetObject(%q, %q) = %+v, %v; want %v", tt.bucket, tt.key, got, err, tt.want)
		}
	}
}

func TestMetadataStoreRejects(t *testing.T) {
	s := openTestStore(t, t.TempDir())
	defer s.Close()
	if err := s.CreateBucket("bkt"); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket("a/b"); !errors.Is(err, errInvalidBucketName) {
		t.Errorf("CreateBucket(a/b): %v", err)
	}
	if err := s.PutObject("other", "k", testObject("")); !errors.Is(err, errNoSuchBucket) {
		t.Errorf("PutObject in a missing bucket: %v", err)
	}
	if err := s.PutObject("bkt", strings.Repeat("k", maxKeyLength+1), testObject("")); !errors.Is(err, errKeyTooLong) {
		t.Errorf("PutObject with a long key: %v", err)
	}
	short := testObject("")
	short.Chunks = short.Chunks[:1]
	if err := s.PutObject("bkt", "k", short); err == nil {
		t.Error("PutObject accepted an object with missing data")
	}
	if _, err := s.GetObject("bkt", "k"); !errors.Is(err, errNoSuchKey) {
		t.Errorf("GetObject after a rejected PutObject: %v", err)
	}
}

func TestCreateBucketKeepsExisting(t *testing.T) {
	s := openTestStore(t, t.TempDir())
	defer s.Close()
	created := func() string {
		value, err := s.db.Get(bucketKey("bkt"), nil)
		if err != nil {
			t.Fatal(err)
		}
		return string(value)
	}
	if err := s.CreateBucket("bkt"); err != nil {
		t.Fatal(err)
	}
	before := created()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := s.CreateBucket("bkt"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if after := created(); after != before {
		t.Errorf("bucket changed from %s to %s", before, after)
	}
}

func TestMetadataStoreOpensOnce(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir)
	if second, err := OpenMetadataStore(dir); err == nil {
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
func TestMetadataStoreAfterFailedSync(t *testing.T) {
	dir := t.TempDir()
	files, err := storage.OpenFile(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	fail := false
	s, err := newMetadataStore(failingStorage{files, &fail})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket("bkt"); err != nil {
		t.Fatal(err)
	}
	written := []string{"before"}
	if err := s.PutObject("bkt", "before", testObject("")); err != nil {
		t.Fatal(err)
	}
	fail = true
	if err := s.PutObject("bkt", "during", testObject("")); err == nil {
		t.Error("a write that was not synced succeeded")
	}
	for i := range 3 {
		key := fmt.Sprint("after", i)
		if s.PutObject("bkt", key, testObject("")) == nil {
			written = append(written, key)
		}
	}
	if _, err := s.GetObject("bkt", "before"); err != nil {
		t.Errorf("reading after the failure: %v", err)
	}
	s.Close()

	s = openTestStore(t, dir)
	defer s.Close()
	for _, key := range written {
		if _, err := s.GetObject("bkt", key); err != nil {
			t.Errorf("%s was written, but after a restart: %v", key, err)
		}
	}
	if err := s.PutObject("bkt", "new", testObject("")); err != nil {
		t.Errorf("writing after a restart: %v", err)
	}
}
