// Package store_test holds the tests that every metadata store must pass.
package store_test

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omninguyen/lakestore/lake/s3api"
)

// NewObject returns metadata that uses every field. Its chunks differ from those
// of an object with another ETag.
func NewObject(etag string) *s3api.ObjectMetadata {
	return &s3api.ObjectMetadata{
		Size:         12,
		ETag:         etag,
		LastModified: time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC),
		Headers:      map[string]string{"Content-Type": "text/plain"},
		UserMetadata: map[string]string{"owner": "ảnh"},
		Checksum:     &s3api.Checksum{Algorithm: "CRC32", Value: "AAAAAA=="},
		Chunks:       []s3api.Chunk{{FileID: "3," + etag, Size: 8}, {FileID: "4," + etag, Size: 4}},
	}
}

// TestMetadataStore runs the tests on a database that has no buckets. Each call
// of open must return a new store for that same database, as after a restart.
func TestMetadataStore(t *testing.T, open func(t *testing.T) s3api.MetadataStore) {
	ctx := t.Context()
	s := open(t)
	for _, bucket := range []string{"bkt", "bkt2"} {
		if err := s.CreateBucket(ctx, bucket); err != nil {
			t.Fatal(err)
		}
	}

	// Each differs from another key in a way that a database or a file system
	// may ignore, or cannot be stored as text everywhere.
	keys := []string{
		"a/b", "a//b", "a/b/", "/a/b", "a/./b", "A/b", "a/b ", " a/b", "a/b\x00", "a\nb",
		"é", "e\u0301", "ảnh +1.png", "100%_'\"\\", "bkt2/k", "2x", strings.Repeat("k", 1024),
	}
	for i, key := range keys {
		for _, etag := range []string{"old", fmt.Sprint(i)} {
			if err := s.PutObject(ctx, "bkt", key, NewObject(etag), nil); err != nil {
				t.Fatalf("PutObject(%q): %v", key, err)
			}
		}
	}
	empty := &s3api.ObjectMetadata{ETag: "e", LastModified: NewObject("").LastModified}
	if err := s.PutObject(ctx, "bkt", "empty", empty, nil); err != nil {
		t.Fatal(err)
	}
	// The metadata of a large object is larger than some databases accept.
	large := NewObject("large")
	large.Size = 512 << 30
	for i := range 2 { // the second time, the store has to write as much garbage
		large.Chunks = make([]s3api.Chunk, 1<<16)
		for j := range large.Chunks {
			large.Chunks[j] = s3api.Chunk{FileID: fmt.Sprintf("%d,%d1637037d6", j, i), Size: 8 << 20}
		}
		if err := s.PutObject(ctx, "bkt", "large", large, nil); err != nil {
			t.Fatal(err)
		}
	}

	check := func(t *testing.T, s s3api.MetadataStore) {
		t.Helper()
		want := map[string]*s3api.ObjectMetadata{"empty": empty, "large": large}
		for i, key := range keys {
			want[key] = NewObject(fmt.Sprint(i))
		}
		for key, want := range want {
			if got, err := s.GetObject(ctx, "bkt", key); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("GetObject(%.40q) = %.200v, %v", key, got, err)
			}
		}
	}
	t.Run("Get", func(t *testing.T) { check(t, s) })

	t.Run("Missing", func(t *testing.T) {
		for _, tt := range []struct {
			bucket, key string
			want        error
		}{
			{"bkt", "a", s3api.ErrNoSuchKey},
			{"bkt", "a/B", s3api.ErrNoSuchKey},
			{"bkt2", "k", s3api.ErrNoSuchKey},
			{"bkt2", "x", s3api.ErrNoSuchKey}, // not "2x" in bkt
			{"bkt2", "a/b", s3api.ErrNoSuchKey},
			{"other", "a/b", s3api.ErrNoSuchBucket},
		} {
			if got, err := s.GetObject(ctx, tt.bucket, tt.key); got != nil || !errors.Is(err, tt.want) {
				t.Errorf("GetObject(%q, %q) = %v, %v; want %v", tt.bucket, tt.key, got, err, tt.want)
			}
		}
		if err := s.PutObject(ctx, "other", "k", NewObject(""), nil); !errors.Is(err, s3api.ErrNoSuchBucket) {
			t.Errorf("PutObject in a missing bucket: %v", err)
		}
	})

	t.Run("Concurrent", func(t *testing.T) {
		var wg sync.WaitGroup
		var created atomic.Int32
		for i := range 8 {
			wg.Go(func() {
				if err := s.CreateBucket(ctx, "shared"); err == nil {
					created.Add(1)
				} else if !errors.Is(err, s3api.ErrBucketAlreadyOwnedByYou) {
					t.Errorf("CreateBucket: %v", err)
				}
				own, etag := fmt.Sprint("own", i), fmt.Sprint(i)
				for _, key := range []string{own, "same"} {
					if err := s.PutObject(ctx, "shared", key, NewObject(etag), nil); err != nil {
						t.Errorf("PutObject(%q): %v", key, err)
					}
				}
				if got, err := s.GetObject(ctx, "shared", own); err != nil || got.ETag != etag {
					t.Errorf("GetObject(%q) after writing it: %v, %v", own, got, err)
				}
			})
		}
		wg.Wait()
		if created.Load() != 1 {
			t.Errorf("the bucket was created %d times", created.Load())
		}
		if _, err := s.GetObject(ctx, "shared", "same"); err != nil {
			t.Error(err)
		}
	})

	t.Run("Check", func(t *testing.T) {
		var got *s3api.ObjectMetadata
		refuse := errors.New("refused")
		for _, tt := range []struct {
			key     string
			result  error
			current *s3api.ObjectMetadata
			after   string // ETag, empty if there must be no object
		}{
			{"checked", refuse, nil, ""},
			{"checked", nil, nil, "0"},
			{"checked", refuse, NewObject("0"), "0"},
			{"checked", nil, NewObject("0"), "1"},
		} {
			etag := "1"
			if tt.current == nil {
				etag = "0"
			}
			err := s.PutObject(ctx, "bkt2", tt.key, NewObject(etag), func(current *s3api.ObjectMetadata) error {
				got = current
				return tt.result
			})
			if !errors.Is(err, tt.result) || !reflect.DeepEqual(got, tt.current) {
				t.Errorf("PutObject: %v, checked %v; want %v, %v", err, got, tt.result, tt.current)
			}
			after, err := s.GetObject(ctx, "bkt2", tt.key)
			if tt.after == "" && !errors.Is(err, s3api.ErrNoSuchKey) || tt.after != "" && (err != nil || after.ETag != tt.after) {
				t.Errorf("object after the write: %v, %v; want ETag %q", after, err, tt.after)
			}
		}
		if err := s.PutObject(ctx, "other", "k", NewObject(""), func(*s3api.ObjectMetadata) error { return refuse }); !errors.Is(err, s3api.ErrNoSuchBucket) {
			t.Errorf("PutObject in a missing bucket: %v", err)
		}
	})

	// Of the writers that want no object, one must win. Those that replace the
	// object they have read must not lose the write of another.
	t.Run("ConcurrentCheck", func(t *testing.T) {
		var wg sync.WaitGroup
		var first atomic.Int32
		exists := errors.New("exists")
		for i := range 8 {
			wg.Go(func() {
				err := s.PutObject(ctx, "bkt2", "once", NewObject(fmt.Sprint(i)), func(current *s3api.ObjectMetadata) error {
					if current != nil {
						return exists
					}
					return nil
				})
				if err == nil {
					first.Add(1)
				} else if !errors.Is(err, exists) {
					t.Errorf("PutObject: %v", err)
				}
				changed := errors.New("changed")
				etagOf := func(object *s3api.ObjectMetadata) string {
					if object == nil {
						return ""
					}
					return object.ETag
				}
				for done := 0; done < 5; {
					read, err := s.GetObject(ctx, "bkt2", "counter")
					if err != nil && !errors.Is(err, s3api.ErrNoSuchKey) {
						t.Errorf("GetObject: %v", err)
						return
					}
					err = s.PutObject(ctx, "bkt2", "counter", NewObject(etagOf(read)+"x"), func(current *s3api.ObjectMetadata) error {
						if etagOf(current) != etagOf(read) {
							return changed
						}
						return nil
					})
					if err == nil {
						done++
					} else if !errors.Is(err, changed) {
						t.Errorf("PutObject: %v", err)
						return
					}
				}
			})
		}
		wg.Wait()
		if first.Load() != 1 {
			t.Errorf("%d writers found no object", first.Load())
		}
		if got, err := s.GetObject(ctx, "bkt2", "counter"); err != nil || len(got.ETag) != 40 {
			t.Errorf("counter after 40 writes: %v, %v", got, err)
		}
	})

	t.Run("Delete", func(t *testing.T) { testDelete(t, s) })
	t.Run("ListBuckets", func(t *testing.T) { testListBuckets(t, s) })
	t.Run("List", func(t *testing.T) { testList(t, s) })
	t.Run("ListDuringWrites", func(t *testing.T) { testListDuringWrites(t, s) })
	t.Run("Upload", func(t *testing.T) { testUpload(t, s) })
	t.Run("ListUploads", func(t *testing.T) { testListUploads(t, s) })
	t.Run("CompleteUpload", func(t *testing.T) { testCompleteUpload(t, s) })
	t.Run("ConcurrentCompletion", func(t *testing.T) { testConcurrentCompletion(t, s) })
	t.Run("WriteDuringCompletion", func(t *testing.T) { testWriteDuringCompletion(t, s) })
	t.Run("ConcurrentParts", func(t *testing.T) { testConcurrentParts(t, s) })
	t.Run("Garbage", func(t *testing.T) { testGarbage(t, s) })
	t.Run("GarbageOfUpload", func(t *testing.T) { testGarbageOfUpload(t, s) })
	t.Run("DeleteBucket", func(t *testing.T) { testDeleteBucket(t, s) })
	t.Run("DeleteBucketDuringWrites", func(t *testing.T) { testDeleteBucketDuringWrites(t, s) })
	t.Run("GarbageOfRaces", func(t *testing.T) { testGarbageOfRaces(t, s) })
	t.Run("TableBuckets", func(t *testing.T) { testTableBuckets(t, s) })
	t.Run("Namespaces", func(t *testing.T) { testNamespaces(t, s) })
	t.Run("Tables", func(t *testing.T) { testTables(t, s) })
	t.Run("ListTables", func(t *testing.T) { testListTables(t, s) })
	t.Run("TableStorage", func(t *testing.T) { testTableStorage(t, s) })
	t.Run("DeleteTableDuringWrites", func(t *testing.T) { testDeleteTableDuringWrites(t, s) })
	t.Run("CreateDuringDeletion", func(t *testing.T) { testCreateDuringDeletion(t, s) })

	t.Run("CreateExisting", func(t *testing.T) {
		if err := s.CreateBucket(ctx, "bkt"); !errors.Is(err, s3api.ErrBucketAlreadyOwnedByYou) {
			t.Errorf("CreateBucket: %v", err)
		}
		check(t, s)
	})

	t.Run("Reopen", func(t *testing.T) {
		if err := s.DeleteObject(ctx, "bkt2", "counter", nil); err != nil {
			t.Fatal(err)
		}
		checkGarbage(t, s)
		for _, etag := range []string{"replaced", "0"} {
			if err := s.PutObject(ctx, "bkt", keys[0], NewObject(etag), nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s := open(t)
		check(t, s)
		if _, err := s.GetObject(ctx, "bkt2", "counter"); !errors.Is(err, s3api.ErrNoSuchKey) {
			t.Errorf("GetObject of a deleted object: %v", err)
		}
		checkGarbage(t, s, "0", "replaced")
		if err := s.AbortUpload(ctx, "bkt", "k", uploadID(0)); err != nil {
			t.Errorf("AbortUpload of an older upload: %v", err)
		}
		checkGarbage(t, s, "kept")
		checkTables(t, s)
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
}

func testDelete(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	keys := []string{"del", "del/", "del//", "del\x00", "Del"}
	for _, key := range keys {
		if err := s.PutObject(ctx, "bkt2", key, NewObject(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	refused := errors.New("refused")
	for _, tt := range []struct {
		key     string
		check   error
		current *s3api.ObjectMetadata
		want    error
	}{
		{"de", nil, nil, nil},
		{"de", refused, nil, refused},
		{"del", refused, NewObject("del"), refused},
		{"del", nil, NewObject("del"), nil},
		{"del", nil, nil, nil},
	} {
		calls := 0
		err := s.DeleteObject(ctx, "bkt2", tt.key, func(current *s3api.ObjectMetadata) error {
			calls++
			if !reflect.DeepEqual(current, tt.current) {
				t.Errorf("DeleteObject(%q) checked %v, want %v", tt.key, current, tt.current)
			}
			return tt.check
		})
		if !errors.Is(err, tt.want) || calls == 0 {
			t.Errorf("DeleteObject(%q): %v after %d checks, want %v", tt.key, err, calls, tt.want)
		}
	}
	checkGarbage(t, s, "del")
	for i, key := range keys {
		if got, err := s.GetObject(ctx, "bkt2", key); (err == nil) != (i > 0) || i == 0 && !errors.Is(err, s3api.ErrNoSuchKey) {
			t.Errorf("GetObject(%q) after %q was deleted: %v, %v", key, keys[0], got, err)
		}
		for range 2 {
			if err := s.DeleteObject(ctx, "bkt2", key, nil); err != nil {
				t.Errorf("DeleteObject(%q): %v", key, err)
			}
		}
	}
	checkGarbage(t, s, keys[1:]...)
	if err := s.DeleteObject(ctx, "other", "k", func(*s3api.ObjectMetadata) error { return refused }); !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("DeleteObject in a missing bucket: %v", err)
	}
	if err := s.PutObject(ctx, "bkt2", "del", NewObject("again"), func(current *s3api.ObjectMetadata) error {
		if current != nil {
			t.Errorf("a deleted object is current: %v", current)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
}

func testListBuckets(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	before := time.Now().Add(-time.Minute)
	create := func(name string) {
		if err := s.CreateBucket(ctx, name); err != nil {
			t.Fatal(err)
		}
		if bucket, err := s.GetBucket(ctx, name); err != nil || bucket.Name != name || !bucket.Created.After(before) || bucket.Created.After(time.Now()) {
			t.Errorf("GetBucket(%q) = %v, %v", name, bucket, err)
		}
	}
	testListNames(t, "-", create, func(prefix, after string, limit int) (names []string, err error) {
		list, err := s.ListBuckets(ctx, prefix, after, limit)
		for _, bucket := range list {
			names = append(names, bucket.Name)
			if want, err := s.GetBucket(ctx, bucket.Name); err != nil || !reflect.DeepEqual(bucket, want) {
				t.Errorf("listed %v, want %v, %v", bucket, want, err)
			}
		}
		return names, err
	})
	if bucket, err := s.GetBucket(ctx, "names-"); bucket != nil || !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("GetBucket of a missing bucket = %v, %v", bucket, err)
	}
	if all, err := s.ListBuckets(ctx, "", "", math.MaxInt); err != nil || len(all) < 10 || all[0].Name != "bkt" {
		t.Errorf("all buckets: %v, %v", all, err)
	}
}

// testListNames tests a list that is sorted by names, which can have this
// special character. There can be others, but not between those that it creates.
func testListNames(t *testing.T, special string, create func(name string), list func(prefix, after string, limit int) ([]string, error)) {
	t.Helper()
	names := []string{"names", "names" + special + "1", "names0", "names1", "names10"}
	slices.Sort(names)
	for _, i := range []int{4, 0, 2, 3, 1} {
		create(names[i])
	}
	create("name")
	create("namet")
	for _, tt := range []struct {
		prefix, after string
		limit         int
		want          []string
	}{
		{"names", "", math.MaxInt, names},
		{"names", "", 5, names},
		{"names", "", 4, names[:4]},
		{"names", names[1], 2, names[2:4]},
		{"names", names[1][:len(names[1])-1], 2, names[1:3]},
		{"names", "name", 1, names[:1]},
		{"names", names[4], 9, nil},
		{"names", "namet", 9, nil},
		{names[1], "", 9, slices.DeleteFunc(slices.Clone(names), func(name string) bool { return !strings.HasPrefix(name, names[1]) })},
		{"namesx", "", 9, nil},
		{"", names[3], 2, []string{names[4], "namet"}},
	} {
		if got, err := list(tt.prefix, tt.after, tt.limit); err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("list(%q, %q, %d) = %v, %v; want %v", tt.prefix, tt.after, tt.limit, got, err, tt.want)
		}
	}
}

// listed returns what a list says about an object, or a common prefix if that is
// nil.
func listed(key string, object *s3api.ObjectMetadata) s3api.ListedObject {
	if object == nil {
		return s3api.ListedObject{Key: key, CommonPrefix: true}
	}
	return s3api.ListedObject{Key: key, Size: object.Size, ETag: object.ETag, LastModified: object.LastModified, Checksum: object.Checksum}
}

// selected returns what a query selects from keys, which are sorted. Unlike a
// store, it goes through all of them.
func selected(keys []string, query s3api.ListQuery) []s3api.ListedObject {
	var list []s3api.ListedObject
	seen := make(map[string]bool)
	for _, key := range keys {
		rest, ok := strings.CutPrefix(key, query.Prefix)
		if !ok {
			continue
		}
		item := listed(key, NewObject(key))
		if query.Delimiter != "" && strings.Contains(rest, query.Delimiter) {
			item = listed(query.Prefix+strings.SplitAfterN(rest, query.Delimiter, 2)[0], nil)
		}
		if item.Key > query.After && !seen[item.Key] && len(list) < query.Limit {
			seen[item.Key] = true
			list = append(list, item)
		}
	}
	return list
}

// randomText returns a source of random numbers, and a function that puts up to
// maxParts texts together. They have what sorts first and last, and what a
// database could take for a separator.
func randomText() (random *rand.Rand, text func(maxParts int) string) {
	random = rand.New(rand.NewPCG(1, 2))
	return random, func(maxParts int) string {
		parts := []string{"a", "b", "/", "//", "\x00", "\x01", "\xf4\x8f\xbf\xbf", "é", "/a", "0"}
		var b strings.Builder
		for range random.IntN(maxParts + 1) {
			b.WriteString(parts[random.IntN(len(parts))])
		}
		return b.String()
	}
}

func testList(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for _, bucket := range []string{"list", "list-2", "list0", "lis", "list.none"} {
		if err := s.CreateBucket(ctx, bucket); err != nil {
			t.Fatal(err)
		}
	}
	random, text := randomText()
	keys := map[string]bool{"a/": true, "a": true, "a/b/c": true}
	for len(keys) < 300 {
		if key := text(6); key != "" {
			keys[key] = true
		}
	}
	sorted := slices.Sorted(maps.Keys(keys))
	for key := range keys {
		if err := s.PutObject(ctx, "list", key, NewObject(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, bucket := range []string{"list-2", "list0", "lis"} { // sort around it
		if err := s.PutObject(ctx, bucket, "a/other", NewObject("other"), nil); err != nil {
			t.Fatal(err)
		}
	}

	list := func(query s3api.ListQuery) []s3api.ListedObject {
		t.Helper()
		got, err := s.ListObjects(ctx, "list", query)
		if err != nil {
			t.Fatalf("ListObjects(%+v): %v", query, err)
		}
		var items []s3api.ListedObject
		for _, item := range got {
			items = append(items, *item)
		}
		if want := selected(sorted, query); !reflect.DeepEqual(items, want) {
			t.Fatalf("ListObjects(%+v) = %.500v, want %.500v", query, items, want)
		}
		return items
	}
	list(s3api.ListQuery{Limit: 1})
	list(s3api.ListQuery{Limit: 1000})
	for range 2000 {
		query := s3api.ListQuery{Prefix: text(2), Delimiter: text(1), After: text(4), Limit: 1 + random.IntN(20)}
		if random.IntN(2) == 0 {
			query.After = query.Prefix + query.After
		}
		list(query)
	}
	for _, delimiter := range []string{"", "/", "a", "//", "/a"} { // page by page
		query := s3api.ListQuery{Delimiter: delimiter, Limit: 7}
		var all []s3api.ListedObject
		for {
			page := list(query)
			all = append(all, page...)
			if len(page) < query.Limit {
				break
			}
			query.After = page[len(page)-1].Key
		}
		if want := selected(sorted, s3api.ListQuery{Delimiter: delimiter, Limit: math.MaxInt}); !reflect.DeepEqual(all, want) {
			t.Errorf("pages with delimiter %q have %d items, want %d", delimiter, len(all), len(want))
		}
	}

	for _, query := range []s3api.ListQuery{{Limit: 1}, {Prefix: "a", Delimiter: "/", After: "a", Limit: 1000}} {
		if got, err := s.ListObjects(ctx, "list.none", query); len(got) != 0 || err != nil {
			t.Errorf("ListObjects(%+v) of an empty bucket = %v, %v", query, got, err)
		}
		if got, err := s.ListObjects(ctx, "other", query); len(got) != 0 || !errors.Is(err, s3api.ErrNoSuchBucket) {
			t.Errorf("ListObjects(%+v) of a missing bucket = %v, %v", query, got, err)
		}
	}
}

// testListDuringWrites checks that the objects that are there all the time are
// listed once, whatever happens to others between the pages.
func testListDuringWrites(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	if err := s.CreateBucket(ctx, "changing"); err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := range 50 {
		key := fmt.Sprintf("%02d", i)
		want = append(want, key)
		if err := s.PutObject(ctx, "changing", key, NewObject(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	for writer := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				key := fmt.Sprintf("%02d/%d", (i*7+writer)%50, writer)
				if err := s.PutObject(ctx, "changing", key, NewObject(key), nil); err != nil {
					t.Errorf("PutObject: %v", err)
				}
				if err := s.DeleteObject(ctx, "changing", key, nil); err != nil {
					t.Errorf("DeleteObject: %v", err)
				}
			}
		})
	}
	for range 20 {
		var got []string
		query := s3api.ListQuery{Limit: 3}
		for {
			page, err := s.ListObjects(ctx, "changing", query)
			if err != nil {
				t.Errorf("ListObjects: %v", err)
			}
			for _, object := range page {
				query.After = object.Key
				if !strings.Contains(object.Key, "/") {
					got = append(got, object.Key)
				}
			}
			if len(page) < query.Limit {
				break
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("listed %v, want %v", got, want)
		}
	}
	close(done)
	wg.Wait()
}

// uploadID returns a different upload ID for each number.
func uploadID(n int) string { return fmt.Sprintf("%032x", n) }

func newUpload(contentType string) *s3api.UploadMetadata {
	return &s3api.UploadMetadata{
		Initiated:         time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC),
		Headers:           map[string]string{"Content-Type": contentType},
		UserMetadata:      map[string]string{"owner": "ảnh"},
		ChecksumAlgorithm: "CRC32",
		ChecksumType:      "COMPOSITE",
	}
}

func testListUploads(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for _, bucket := range []string{"uploads", "uploads-2", "uploads0", "uploads.none"} {
		if err := s.CreateBucket(ctx, bucket); err != nil {
			t.Fatal(err)
		}
	}
	random, text := randomText()
	uploads := make(map[[2]string]bool) // by key and ID
	for len(uploads) < 200 {
		if key := text(4); key != "" {
			uploads[[2]string{key, uploadID(random.IntN(50))}] = true
		}
	}
	sorted := slices.SortedFunc(maps.Keys(uploads), func(a, b [2]string) int { return slices.Compare(a[:], b[:]) })
	for upload := range uploads {
		if err := s.CreateUpload(ctx, "uploads", upload[0], upload[1], newUpload("")); err != nil {
			t.Fatal(err)
		}
	}
	for _, bucket := range []string{"uploads-2", "uploads0"} { // sort around it
		if err := s.CreateUpload(ctx, bucket, "a/other", uploadID(1), newUpload("")); err != nil {
			t.Fatal(err)
		}
	}

	// selected goes through all uploads, unlike a store.
	selected := func(query s3api.ListQuery, afterID string) (list []s3api.ListedUpload) {
		seen := make(map[string]bool)
		for _, upload := range sorted {
			key, id := upload[0], upload[1]
			rest, ok := strings.CutPrefix(key, query.Prefix)
			if !ok || len(list) == query.Limit {
				continue
			}
			if query.Delimiter != "" && strings.Contains(rest, query.Delimiter) {
				prefix := query.Prefix + strings.SplitAfterN(rest, query.Delimiter, 2)[0]
				if prefix > query.After && !seen[prefix] {
					seen[prefix] = true
					list = append(list, s3api.ListedUpload{Key: prefix, CommonPrefix: true})
				}
			} else if key > query.After || key == query.After && afterID != "" && id > afterID {
				metadata := newUpload("")
				list = append(list, s3api.ListedUpload{Key: key, UploadID: id, Initiated: metadata.Initiated, ChecksumAlgorithm: "CRC32", ChecksumType: "COMPOSITE"})
			}
		}
		return list
	}
	list := func(query s3api.ListQuery, afterID string) []s3api.ListedUpload {
		t.Helper()
		got, err := s.ListUploads(ctx, "uploads", query, afterID)
		if err != nil {
			t.Fatalf("ListUploads(%+v, %q): %v", query, afterID, err)
		}
		var items []s3api.ListedUpload
		for _, item := range got {
			items = append(items, *item)
		}
		if want := selected(query, afterID); !reflect.DeepEqual(items, want) {
			t.Fatalf("ListUploads(%+v, %q) = %.500v, want %.500v", query, afterID, items, want)
		}
		return items
	}
	for range 2000 {
		query := s3api.ListQuery{Prefix: text(2), Delimiter: text(1), After: text(4), Limit: 1 + random.IntN(20)}
		if random.IntN(2) == 0 {
			query.After = sorted[random.IntN(len(sorted))][0]
		}
		afterID := ""
		if query.After != "" && random.IntN(2) == 0 {
			afterID = uploadID(random.IntN(50))
		}
		list(query, afterID)
	}
	for _, delimiter := range []string{"", "/", "a"} { // page by page
		query, afterID := s3api.ListQuery{Delimiter: delimiter, Limit: 7}, ""
		var all []s3api.ListedUpload
		for {
			page := list(query, afterID)
			all = append(all, page...)
			if len(page) < query.Limit {
				break
			}
			query.After, afterID = page[len(page)-1].Key, page[len(page)-1].UploadID
		}
		if want := selected(s3api.ListQuery{Delimiter: delimiter, Limit: math.MaxInt}, ""); !reflect.DeepEqual(all, want) {
			t.Errorf("pages with delimiter %q have %d items, want %d", delimiter, len(all), len(want))
		}
	}

	for bucket, want := range map[string]error{"uploads.none": nil, "other": s3api.ErrNoSuchBucket} {
		if got, err := s.ListUploads(ctx, bucket, s3api.ListQuery{Limit: 1}, ""); len(got) != 0 || !errors.Is(err, want) {
			t.Errorf("ListUploads of %q = %v, %v", bucket, got, err)
		}
	}
	first := sorted[0]
	if err := s.AbortUpload(ctx, "uploads", first[0], first[1]); err != nil {
		t.Fatal(err)
	}
	sorted = sorted[1:]
	list(s3api.ListQuery{Limit: 1000}, "")
}

func newPart(number int, etag string) *s3api.PartMetadata {
	object := NewObject(etag)
	return &s3api.PartMetadata{
		Number:       number,
		Size:         object.Size,
		ETag:         etag,
		LastModified: object.LastModified,
		Checksum:     object.Checksum,
		Chunks:       object.Chunks,
	}
}

func testUpload(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	if err := s.CreateUpload(ctx, "other", "k", uploadID(99), newUpload("")); !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("CreateUpload in a missing bucket: %v", err)
	}
	// The first one stays until the store is opened again.
	keys := []string{"k", "k", "k\x00", "k/" + uploadID(1), "k\x00" + uploadID(1), strings.Repeat("\x00", 1024)}
	for i, key := range keys {
		if err := s.CreateUpload(ctx, "bkt", key, uploadID(i), newUpload(fmt.Sprint(i))); err != nil {
			t.Fatalf("CreateUpload(%q): %v", key, err)
		}
	}
	for i, key := range keys {
		if got, err := s.GetUpload(ctx, "bkt", key, uploadID(i)); err != nil || !reflect.DeepEqual(got, newUpload(fmt.Sprint(i))) {
			t.Errorf("GetUpload(%q) = %v, %v", key, got, err)
		}
	}
	missing := func(name string, want error, bucket, key, uploadID string) {
		t.Helper()
		_, getErr := s.GetUpload(ctx, bucket, key, uploadID)
		putErr := s.PutPart(ctx, bucket, key, uploadID, newPart(1, "x"))
		_, listErr := s.ListParts(ctx, bucket, key, uploadID, 0, 1)
		abortErr := s.AbortUpload(ctx, bucket, key, uploadID)
		for _, err := range []error{getErr, putErr, listErr, abortErr} {
			if !errors.Is(err, want) {
				t.Errorf("%s: %v, want %v", name, err, want)
			}
		}
	}
	missing("other ID", s3api.ErrNoSuchUpload, "bkt", "k", uploadID(50))
	missing("ID of another key", s3api.ErrNoSuchUpload, "bkt", "k", uploadID(2))
	missing("upload in another bucket", s3api.ErrNoSuchUpload, "bkt2", "k", uploadID(1))
	missing("missing bucket", s3api.ErrNoSuchBucket, "other", "k", uploadID(1))

	put := func(upload, number int, etag string) {
		t.Helper()
		if err := s.PutPart(ctx, "bkt", keys[upload], uploadID(upload), newPart(number, etag)); err != nil {
			t.Errorf("PutPart(%d): %v", number, err)
		}
	}
	checkGarbage(t, s)
	put(0, 7, "kept")
	for _, number := range []int{10000, 2, 1, 10} {
		put(1, number, fmt.Sprint(number))
	}
	put(1, 2, "new")
	put(1, 2, "newer")
	checkGarbage(t, s, "2", "new")

	want := []*s3api.PartMetadata{newPart(1, "1"), newPart(2, "newer"), newPart(10, "10"), newPart(10000, "10000")}
	for _, tt := range []struct {
		after, limit int
		want         []*s3api.PartMetadata
	}{{0, 9, want}, {0, 4, want}, {0, 3, want[:3]}, {1, 2, want[1:3]}, {3, 1, want[2:3]}, {9999, 9, want[3:]}, {10000, 9, nil}, {math.MaxInt32, 9, nil}} {
		if got, err := s.ListParts(ctx, "bkt", "k", uploadID(1), tt.after, tt.limit); err != nil || len(got) != len(tt.want) || len(got) > 0 && !reflect.DeepEqual(got, tt.want) {
			t.Errorf("ListParts after %d, limit %d = %v, %v", tt.after, tt.limit, got, err)
		}
	}
	if err := s.AbortUpload(ctx, "bkt", "k", uploadID(1)); err != nil {
		t.Errorf("AbortUpload: %v", err)
	}
	checkGarbage(t, s, "1", "newer", "10", "10000")
	missing("aborted upload", s3api.ErrNoSuchUpload, "bkt", "k", uploadID(1))
	for i, key := range keys {
		if _, err := s.GetUpload(ctx, "bkt", key, uploadID(i)); i != 1 && err != nil {
			t.Errorf("GetUpload(%q) after another was aborted: %v", key, err)
		}
	}
	if _, err := s.GetObject(ctx, "bkt", "k"); !errors.Is(err, s3api.ErrNoSuchKey) {
		t.Errorf("GetObject of an unfinished upload: %v", err)
	}
}

// Every part must become garbage exactly once, whether it is replaced, left when
// the upload ends, or refused. Otherwise its data would never be deleted.
func testConcurrentParts(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	for round := range 5 {
		id := uploadID(100 + round)
		if err := s.CreateUpload(ctx, "bkt2", "parts", id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		const writers, writes = 8, 10
		started := make(chan struct{}, writers*writes)
		var written []string
		var wg sync.WaitGroup
		for i := range writers {
			for j := range writes {
				written = append(written, fmt.Sprintf("%d-%d", i, j))
			}
			wg.Go(func() {
				for j := range writes {
					part := newPart(1+j%2, fmt.Sprintf("%d-%d", i, j))
					err := s.PutPart(ctx, "bkt2", "parts", id, part)
					if errors.Is(err, s3api.ErrNoSuchUpload) {
						err = s.AddGarbage(ctx, s3api.NewGarbage(part.Chunks))
					}
					if err != nil {
						t.Errorf("PutPart: %v", err)
					}
					started <- struct{}{}
				}
			})
		}
		for range writers * writes / 2 {
			<-started
		}
		if err := s.AbortUpload(ctx, "bkt2", "parts", id); err != nil {
			t.Errorf("AbortUpload: %v", err)
		}
		wg.Wait()
		checkGarbage(t, s, written...)
	}
}

// checkGarbage deletes all garbage, which must be the data of the objects and
// parts with these ETags. Without any, it only makes room for the next check.
func checkGarbage(t *testing.T, s s3api.MetadataStore, etags ...string) {
	t.Helper()
	ctx := t.Context()
	got := make(map[string]int)
	due := time.Now().Add(24 * time.Hour)
	for last := ""; ; {
		list, err := s.ListGarbage(ctx, due, last, 7)
		if err != nil {
			t.Fatalf("ListGarbage: %v", err)
		}
		if len(list) == 0 {
			break
		}
		last = list[len(list)-1].ID
		for _, garbage := range list {
			for _, chunk := range garbage.Chunks {
				got[chunk.FileID]++
			}
			garbage.Chunks = nil
		}
		if err := s.UpdateGarbage(ctx, list); err != nil {
			t.Fatalf("UpdateGarbage: %v", err)
		}
	}
	if list, err := s.ListGarbage(ctx, due, "", 7); err != nil || len(list) != 0 {
		t.Errorf("garbage after it was deleted: %v, %v", list, err)
	}
	if len(etags) == 0 {
		return
	}
	want := make(map[string]int)
	for _, etag := range etags {
		for _, chunk := range NewObject(etag).Chunks {
			want[chunk.FileID] = 1
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("garbage is %v, want %v", got, want)
	}
}

func testGarbage(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	put := func(etag string, check func(*s3api.ObjectMetadata) error) {
		t.Helper()
		if err := s.PutObject(ctx, "bkt2", "garbage", NewObject(etag), check); err != nil && check == nil {
			t.Fatal(err)
		}
	}
	put("a", nil)
	put("b", func(*s3api.ObjectMetadata) error { return errors.New("refused") })
	if list, err := s.ListGarbage(ctx, time.Now().Add(24*time.Hour), "", 7); err != nil || len(list) != 0 {
		t.Errorf("garbage before anything was replaced: %v, %v", list, err)
	}
	before := time.Now()
	put("b", nil)
	put("c", func(*s3api.ObjectMetadata) error { return nil })
	if list, err := s.ListGarbage(ctx, before, "", 7); err != nil || len(list) != 0 {
		t.Errorf("garbage is due at once: %v, %v", list, err)
	}
	checkGarbage(t, s, "a", "b")

	// The next object has a chunk of this one, and the one after that has the
	// same chunks.
	for i, etag := range []string{"d", "e", "f"} {
		object := NewObject("d")
		object.ETag = etag
		if i > 0 {
			object.Chunks = object.Chunks[1:]
		}
		if err := s.PutObject(ctx, "bkt2", "garbage", object, nil); err != nil {
			t.Fatal(err)
		}
		if got, err := s.GetObject(ctx, "bkt2", "garbage"); err != nil || !reflect.DeepEqual(got, object) {
			t.Errorf("object %s: %v, %v", etag, got, err)
		}
	}
	list, err := s.ListGarbage(ctx, time.Now().Add(24*time.Hour), "", 7)
	var fids []string
	for _, garbage := range list {
		for _, chunk := range garbage.Chunks {
			fids = append(fids, chunk.FileID)
		}
	}
	if slices.Sort(fids); err != nil || !slices.Equal(fids, []string{"3,c", "3,d", "4,c"}) {
		t.Errorf("garbage of objects with the same chunks: %v, %v", fids, err)
	}
	checkGarbage(t, s)

	// Each of these has two chunks.
	start := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	for i, etag := range []string{"0", "1", "2", "3", "4"} {
		if err := s.AddGarbage(ctx, &s3api.Garbage{Due: start.Add(time.Duration(i) * time.Second), Chunks: NewObject(etag).Chunks}); err != nil {
			t.Fatal(err)
		}
	}
	all, err := s.ListGarbage(ctx, start.Add(time.Hour), "", 100)
	if err != nil || len(all) != 5 {
		t.Fatalf("ListGarbage: %v, %v", all, err)
	}
	slices.SortFunc(all, func(a, b *s3api.Garbage) int { return a.Due.Compare(b.Due) })
	for i, garbage := range all {
		if garbage.ID == "" || !garbage.Due.Equal(start.Add(time.Duration(i)*time.Second)) || garbage.Attempts != 0 || !reflect.DeepEqual(garbage.Chunks, NewObject(fmt.Sprint(i)).Chunks) {
			t.Errorf("garbage %d: %+v", i, garbage)
		}
	}
	for _, tt := range []struct {
		due         time.Duration
		limit, want int
	}{{-time.Millisecond, 100, 0}, {0, 100, 1}, {time.Second, 100, 2}, {time.Hour, 1, 1}, {time.Hour, 4, 2}} {
		if list, err := s.ListGarbage(ctx, start.Add(tt.due), "", tt.limit); err != nil || len(list) != tt.want {
			t.Errorf("due after %v, limit %d: %v, %v; want %d", tt.due, tt.limit, list, err, tt.want)
		}
	}

	// One is deleted, another one in part.
	later := &s3api.Garbage{ID: all[1].ID, Due: start.Add(time.Minute), Attempts: 3, Chunks: all[1].Chunks[1:]}
	for range 2 { // the second time, both are gone
		if err := s.UpdateGarbage(ctx, []*s3api.Garbage{{ID: all[0].ID}, later}); err != nil {
			t.Fatal(err)
		}
	}
	if list, err := s.ListGarbage(ctx, start.Add(30*time.Second), "", 100); err != nil || len(list) != 3 {
		t.Errorf("garbage after an update: %v, %v", list, err)
	}
	list, err = s.ListGarbage(ctx, start.Add(time.Hour), "", 100)
	if err != nil || len(list) != 4 {
		t.Fatalf("garbage after an update: %v, %v", list, err)
	}
	slices.SortFunc(list, func(a, b *s3api.Garbage) int { return a.Due.Compare(b.Due) })
	if got := list[3]; got.ID == later.ID || !got.Due.Equal(later.Due) || got.Attempts != 3 || !reflect.DeepEqual(got.Chunks, later.Chunks) {
		t.Errorf("updated garbage: %+v", got)
	}
	if err := s.UpdateGarbage(ctx, nil); err != nil {
		t.Errorf("UpdateGarbage of nothing: %v", err)
	}
	checkGarbage(t, s)
}

// The parts that an upload leaves may be listed and deleted in several steps.
func testGarbageOfUpload(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	var etags []string
	for i, end := range []func(id string) error{
		func(id string) error { return s.AbortUpload(ctx, "bkt2", "left", id) },
		func(id string) error {
			return s.CompleteUpload(ctx, "bkt2", "left", id, func(parts []*s3api.PartMetadata, _ *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
				object := NewObject("used")
				object.Chunks = slices.Concat(parts[0].Chunks, parts[2].Chunks)
				return object, nil
			})
		},
	} {
		id := uploadID(500 + i)
		if err := s.CreateUpload(ctx, "bkt2", "left", id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		for number := range 6 {
			part := newPart(number+1, fmt.Sprintf("%d.%d", i, number+1))
			if number == 4 {
				part.Size, part.Chunks = 0, nil
			} else if i == 0 || number != 0 && number != 2 {
				etags = append(etags, part.ETag)
			}
			if err := s.PutPart(ctx, "bkt2", "left", id, part); err != nil {
				t.Fatal(err)
			}
		}
		if err := end(id); err != nil {
			t.Fatal(err)
		}
	}

	due := time.Now().Add(24 * time.Hour)
	seen, err := s.ListGarbage(ctx, due, "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for limit := range 20 {
		var got []*s3api.Garbage
		for last := ""; ; last = got[len(got)-1].ID {
			list, err := s.ListGarbage(ctx, due, last, limit+1)
			if err != nil {
				t.Fatal(err)
			}
			if len(list) == 0 {
				break
			}
			if got = append(got, list...); len(got) > len(seen) {
				break
			}
		}
		if !reflect.DeepEqual(got, seen) {
			t.Errorf("garbage in steps of %d: %v, want %v", limit+1, got, seen)
		}
	}

	// If only what comes last is deleted, the rest must stay.
	var deleted, kept []string
	for i, garbage := range slices.Backward(seen) {
		if len(garbage.Chunks) == 0 || i%2 == 1 {
			for _, chunk := range garbage.Chunks {
				deleted = append(deleted, chunk.FileID)
			}
			if err := s.UpdateGarbage(ctx, []*s3api.Garbage{{ID: garbage.ID}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, etag := range etags {
		if !slices.Contains(deleted, "3,"+etag) {
			kept = append(kept, etag)
		}
	}
	if len(deleted) == 0 || len(kept) == 0 {
		t.Fatalf("deleted %v, kept %v", deleted, kept)
	}
	checkGarbage(t, s, kept...)
}

// All that was written to a key must become garbage exactly once, but for the
// object that is there in the end.
func testGarbageOfRaces(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	if err := s.PutObject(ctx, "bkt2", "busy", NewObject("first"), nil); err != nil {
		t.Fatal(err)
	}
	written := []string{"first"}
	var wg sync.WaitGroup
	for i := range 8 {
		id := uploadID(600 + i)
		if err := s.CreateUpload(ctx, "bkt2", "busy", id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		if err := s.PutPart(ctx, "bkt2", "busy", id, newPart(1, fmt.Sprint("part", i))); err != nil {
			t.Fatal(err)
		}
		written = append(written, fmt.Sprint("part", i))
		for j := range 10 {
			written = append(written, fmt.Sprintf("%d-%d", i, j))
		}
		wg.Go(func() {
			for j := range 10 {
				check := func(*s3api.ObjectMetadata) error { return nil }
				if j%2 == 0 {
					check = nil
				}
				if err := s.PutObject(ctx, "bkt2", "busy", NewObject(fmt.Sprintf("%d-%d", i, j)), check); err != nil {
					t.Errorf("PutObject: %v", err)
				}
				if j%4 == 3 {
					if err := s.DeleteObject(ctx, "bkt2", "busy", nil); err != nil {
						t.Errorf("DeleteObject: %v", err)
					}
				}
				if j == 5 {
					err := s.CompleteUpload(ctx, "bkt2", "busy", id, func(parts []*s3api.PartMetadata, _ *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
						return NewObject(parts[0].ETag), nil
					})
					if err != nil {
						t.Errorf("CompleteUpload: %v", err)
					}
				}
			}
		})
	}
	wg.Wait()
	current, err := s.GetObject(ctx, "bkt2", "busy")
	if errors.Is(err, s3api.ErrNoSuchKey) {
		current = NewObject("none")
	} else if err != nil {
		t.Fatal(err)
	}
	checkGarbage(t, s, slices.DeleteFunc(written, func(etag string) bool { return etag == current.ETag })...)
}

func testDeleteBucket(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	addUpload := func(bucket, key string, id int, etags ...string) {
		t.Helper()
		if err := s.CreateUpload(ctx, bucket, key, uploadID(id), newUpload("")); err != nil {
			t.Fatal(err)
		}
		for i, etag := range etags {
			if err := s.PutPart(ctx, bucket, key, uploadID(id), newPart(i+1, etag)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i, bucket := range []string{"gone", "gone-2", "gone0", "gon"} {
		if err := s.CreateBucket(ctx, bucket); err != nil {
			t.Fatal(err)
		}
		if bucket != "gone" { // the others must stay as they are
			addUpload(bucket, "k", 700+i, "other")
			if err := s.PutObject(ctx, bucket, "k", NewObject("other"), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.DeleteBucket(ctx, "other"); !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("DeleteBucket of a missing bucket: %v", err)
	}

	addUpload("gone", "k", 710, "part1", "part2")
	addUpload("gone", "\x00", 711)
	written := []string{"object", "part1", "part2"}
	for i := range 250 { // more than fit in a write
		etag := fmt.Sprint("many", i)
		written = append(written, etag)
		addUpload("gone", fmt.Sprint("many/", i%20), 800+i, etag)
	}
	if err := s.PutObject(ctx, "gone", "\xf4\x8f\xbf\xbf", NewObject("object"), nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteBucket(ctx, "gone"); !errors.Is(err, s3api.ErrBucketNotEmpty) {
		t.Errorf("DeleteBucket with an object: %v", err)
	}
	if uploads, err := s.ListUploads(ctx, "gone", s3api.ListQuery{Limit: 1000}, ""); err != nil || len(uploads) != 252 {
		t.Errorf("%d uploads are left of a bucket that was not deleted, %v", len(uploads), err)
	}
	if err := s.DeleteObject(ctx, "gone", "\xf4\x8f\xbf\xbf", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteBucket(ctx, "gone"); err != nil {
		t.Fatalf("DeleteBucket: %v", err)
	}
	checkGarbage(t, s, written...)

	part := newPart(3, "late")
	for name, err := range map[string]error{
		"DeleteBucket": s.DeleteBucket(ctx, "gone"),
		"PutObject":    s.PutObject(ctx, "gone", "k", NewObject("late"), nil),
		"DeleteObject": s.DeleteObject(ctx, "gone", "k", nil),
		"CreateUpload": s.CreateUpload(ctx, "gone", "k", uploadID(712), newUpload("")),
		"PutPart":      s.PutPart(ctx, "gone", "k", uploadID(710), part),
		"AbortUpload":  s.AbortUpload(ctx, "gone", "k", uploadID(710)),
	} {
		if !errors.Is(err, s3api.ErrNoSuchBucket) {
			t.Errorf("%s in a deleted bucket: %v", name, err)
		}
	}
	if buckets, err := s.ListBuckets(ctx, "gon", "", 10); err != nil || len(buckets) != 3 || buckets[1].Name != "gone-2" {
		t.Errorf("the buckets left are %v, %v", buckets, err)
	}

	// A new bucket with this name has nothing of the old one.
	if err := s.CreateBucket(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPart(ctx, "gone", "k", uploadID(710), part); !errors.Is(err, s3api.ErrNoSuchUpload) {
		t.Errorf("PutPart of an upload in the deleted bucket: %v", err)
	}
	if uploads, err := s.ListUploads(ctx, "gone", s3api.ListQuery{Limit: 10}, ""); err != nil || len(uploads) != 0 {
		t.Errorf("uploads in a new bucket: %v, %v", uploads, err)
	}
	for i, bucket := range []string{"gone-2", "gone0", "gon"} {
		if object, err := s.GetObject(ctx, bucket, "k"); err != nil || object.ETag != "other" {
			t.Errorf("object in %s: %v, %v", bucket, object, err)
		}
		if parts, err := s.ListParts(ctx, bucket, "k", uploadID(701+i), 0, 9); err != nil || len(parts) != 1 {
			t.Errorf("parts in %s: %v, %v", bucket, parts, err)
		}
	}
	checkGarbage(t, s)
}

// testDeleteBucketDuringWrites checks that a bucket is only deleted if no object
// was written, and that nothing which was written is lost.
func testDeleteBucketDuringWrites(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	var written []string
	var mu sync.Mutex
	add := func(etag string) {
		mu.Lock()
		defer mu.Unlock()
		written = append(written, etag)
	}
	for round := range 60 {
		if err := s.CreateBucket(ctx, "contested"); err != nil {
			t.Fatal(err)
		}
		id, etag := func(n int) string { return uploadID(10000 + 10*round + n) }, func(n int) string { return fmt.Sprintf("%d-%d", round, n) }
		for n := range 3 {
			if err := s.CreateUpload(ctx, "contested", "k", id(n), newUpload("")); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.PutPart(ctx, "contested", "k", id(0), newPart(1, etag(0))); err != nil {
			t.Fatal(err)
		}
		add(etag(0))

		var objects atomic.Int32
		var deleted atomic.Bool
		check := func(name string, err error) (ok bool) {
			if err != nil && !errors.Is(err, s3api.ErrNoSuchBucket) && !errors.Is(err, s3api.ErrNoSuchUpload) {
				t.Errorf("%s: %v", name, err)
			}
			return err == nil
		}
		var wg sync.WaitGroup
		if round%3 > 0 { // else only uploads
			wg.Go(func() {
				if check("PutObject", s.PutObject(ctx, "contested", "object", NewObject(etag(1)), nil)) {
					objects.Add(1)
					add(etag(1))
				}
			})
		}
		if round%3 > 1 {
			wg.Go(func() {
				err := s.CompleteUpload(ctx, "contested", "k", id(0), func(parts []*s3api.PartMetadata, _ *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
					return NewObject(parts[0].ETag), nil
				})
				if check("CompleteUpload", err) {
					objects.Add(1)
				}
			})
		}
		for n := range 2 {
			wg.Go(func() {
				if check("PutPart", s.PutPart(ctx, "contested", "k", id(1+n), newPart(1, etag(2+n)))) {
					add(etag(2 + n))
				}
			})
		}
		wg.Go(func() {
			if check("CreateUpload", s.CreateUpload(ctx, "contested", "late", id(4), newUpload(""))) &&
				check("PutPart", s.PutPart(ctx, "contested", "late", id(4), newPart(1, etag(4)))) {
				add(etag(4))
			}
		})
		wg.Go(func() {
			if err := s.DeleteBucket(ctx, "contested"); err == nil {
				deleted.Store(true)
			} else if !errors.Is(err, s3api.ErrBucketNotEmpty) {
				t.Errorf("DeleteBucket: %v", err)
			}
		})
		wg.Wait()

		if deleted.Load() {
			if objects.Load() != 0 {
				t.Fatalf("round %d: the bucket was deleted after %d objects were written", round, objects.Load())
			}
			if err := s.CreateBucket(ctx, "contested"); err != nil {
				t.Fatal(err)
			}
		}
		list, err := s.ListObjects(ctx, "contested", s3api.ListQuery{Limit: 10})
		if err != nil || len(list) != int(objects.Load()) {
			t.Errorf("round %d: objects are %v, %v; want %d", round, list, err, objects.Load())
		}
		if uploads, err := s.ListUploads(ctx, "contested", s3api.ListQuery{Limit: 10}, ""); err != nil || deleted.Load() && len(uploads) != 0 {
			t.Errorf("round %d: uploads are %v, %v", round, uploads, err)
		}
		for _, object := range list {
			if err := s.DeleteObject(ctx, "contested", object.Key, nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.DeleteBucket(ctx, "contested"); err != nil {
			t.Fatal(err)
		}
	}
	checkGarbage(t, s, written...)
}

func testCompleteUpload(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	id := uploadID(200)
	if err := s.CreateUpload(ctx, "bkt2", "done", id, newUpload("")); err != nil {
		t.Fatal(err)
	}
	for _, number := range []int{3, 1, 20} {
		if err := s.PutPart(ctx, "bkt2", "done", id, newPart(number, "part")); err != nil {
			t.Fatal(err)
		}
	}
	never := func([]*s3api.PartMetadata, *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
		t.Error("complete was called without an upload")
		return NewObject("never"), nil
	}
	if err := s.CompleteUpload(ctx, "bkt2", "done", uploadID(201), never); !errors.Is(err, s3api.ErrNoSuchUpload) {
		t.Errorf("CompleteUpload of a missing upload: %v", err)
	}
	if err := s.CompleteUpload(ctx, "other", "done", id, never); !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("CompleteUpload in a missing bucket: %v", err)
	}

	parts := []*s3api.PartMetadata{newPart(1, "part"), newPart(3, "part"), newPart(20, "part")}
	complete := func(object, want *s3api.ObjectMetadata, result error) error {
		return s.CompleteUpload(ctx, "bkt2", "done", id, func(got []*s3api.PartMetadata, current *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
			if !reflect.DeepEqual(got, parts) || !reflect.DeepEqual(current, want) {
				t.Errorf("complete got %v and %v", got, current)
			}
			return object, result
		})
	}
	refused := errors.New("refused")
	if err := complete(NewObject("refused"), nil, refused); !errors.Is(err, refused) {
		t.Errorf("CompleteUpload that is refused: %v", err)
	}
	if _, err := s.GetObject(ctx, "bkt2", "done"); !errors.Is(err, s3api.ErrNoSuchKey) {
		t.Errorf("GetObject after a refused CompleteUpload: %v", err)
	}
	if err := s.PutObject(ctx, "bkt2", "done", NewObject("before"), nil); err != nil {
		t.Fatal(err)
	}
	object := NewObject("after")
	object.UploadID = id
	if err := complete(object, NewObject("before"), nil); err != nil {
		t.Errorf("CompleteUpload: %v", err)
	}
	if got, err := s.GetObject(ctx, "bkt2", "done"); err != nil || !reflect.DeepEqual(got, object) {
		t.Errorf("GetObject after CompleteUpload: %v, %v", got, err)
	}
	if _, err := s.GetUpload(ctx, "bkt2", "done", id); !errors.Is(err, s3api.ErrNoSuchUpload) {
		t.Errorf("GetUpload after CompleteUpload: %v", err)
	}
	if err := s.PutPart(ctx, "bkt2", "done", id, newPart(1, "late")); !errors.Is(err, s3api.ErrNoSuchUpload) {
		t.Errorf("PutPart after CompleteUpload: %v", err)
	}
}

// Of all that ends an upload, only one may succeed. No part may be accepted after
// that.
func testConcurrentCompletion(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for round := range 10 {
		id, key := uploadID(300+round), fmt.Sprintf("race%d", round)
		if err := s.CreateUpload(ctx, "bkt2", key, id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var accepted []string // ETags
		ended := 0
		checkGarbage(t, s)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				if err := s.PutPart(ctx, "bkt2", key, id, newPart(i+1, fmt.Sprint(i))); err == nil {
					mu.Lock()
					accepted = append(accepted, fmt.Sprint(i))
					mu.Unlock()
				} else if !errors.Is(err, s3api.ErrNoSuchUpload) {
					t.Errorf("PutPart: %v", err)
				}
			})
		}
		end := func(err error) {
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ended++
			} else if !errors.Is(err, s3api.ErrNoSuchUpload) {
				t.Errorf("end of the upload: %v", err)
			}
		}
		for range 3 {
			wg.Go(func() {
				end(s.CompleteUpload(ctx, "bkt2", key, id, func([]*s3api.PartMetadata, *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
					return NewObject("done"), nil
				}))
			})
			wg.Go(func() { end(s.AbortUpload(ctx, "bkt2", key, id)) })
		}
		wg.Wait()
		if ended != 1 {
			t.Errorf("the upload ended %d times", ended)
		}
		checkGarbage(t, s, accepted...)
	}
}

// A write that comes while an upload is completed must be seen by it, wait for
// it, or be refused.
func testWriteDuringCompletion(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	complete := func(key, id string, object *s3api.ObjectMetadata, write func()) (parts int, current *s3api.ObjectMetadata, err error) {
		if err := s.CreateUpload(ctx, "bkt2", key, id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		if err := s.PutPart(ctx, "bkt2", key, id, newPart(1, "part")); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		first := true
		err = s.CompleteUpload(ctx, "bkt2", key, id, func(got []*s3api.PartMetadata, now *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
			if first {
				first = false
				go func() {
					defer close(done)
					write()
				}()
				select {
				case <-done:
				case <-time.After(100 * time.Millisecond): // it waits
				}
			}
			parts, current = len(got), now
			return object, nil
		})
		<-done
		return parts, current, err
	}

	var putErr error
	id := uploadID(400)
	parts, _, err := complete("during1", id, NewObject("done"), func() { putErr = s.PutPart(ctx, "bkt2", "during1", id, newPart(2, "part")) })
	if err != nil || (putErr == nil) != (parts == 2) || putErr != nil && !errors.Is(putErr, s3api.ErrNoSuchUpload) {
		t.Errorf("PutPart: %v, CompleteUpload: %v with %d parts", putErr, err, parts)
	}

	id = uploadID(401)
	_, current, err := complete("during2", id, NewObject("done"), func() { putErr = s.PutObject(ctx, "bkt2", "during2", NewObject("put"), nil) })
	got, getErr := s.GetObject(ctx, "bkt2", "during2")
	if err != nil || putErr != nil || getErr != nil || (got.ETag == "put") != (current == nil) {
		t.Errorf("PutObject: %v, CompleteUpload: %v after %v; now there is %v, %v", putErr, err, current, got, getErr)
	}

	id = uploadID(402)
	var otherErr error
	_, _, err = complete("during3", id, NewObject("done"), func() {
		otherErr = s.CompleteUpload(ctx, "bkt2", "during3", id, func([]*s3api.PartMetadata, *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
			return NewObject("other"), nil
		})
	})
	if (err == nil) == (otherErr == nil) || !errors.Is(cmp.Or(err, otherErr), s3api.ErrNoSuchUpload) {
		t.Errorf("two completions of one upload: %v and %v", err, otherErr)
	}
}
