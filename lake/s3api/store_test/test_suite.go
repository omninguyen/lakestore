// Package store_test holds the tests that every metadata store must pass.
package store_test

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omninguyen/lakestore/lake/s3api"
)

// NewObject returns metadata that uses every field.
func NewObject(etag string) *s3api.ObjectMetadata {
	return &s3api.ObjectMetadata{
		Size:         12,
		ETag:         etag,
		LastModified: time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC),
		Headers:      map[string]string{"Content-Type": "text/plain"},
		UserMetadata: map[string]string{"owner": "ảnh"},
		Checksum:     &s3api.Checksum{Algorithm: "CRC32", Value: "AAAAAA=="},
		Chunks:       []s3api.Chunk{{FileID: "3,01637037d6", Size: 8}, {FileID: "4,01637037d7", Size: 4}},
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
	large.Chunks = make([]s3api.Chunk, 1<<16)
	large.Size = 512 << 30
	for i := range large.Chunks {
		large.Chunks[i] = s3api.Chunk{FileID: fmt.Sprintf("%d,01637037d6", i), Size: 8 << 20}
	}
	if err := s.PutObject(ctx, "bkt", "large", large, nil); err != nil {
		t.Fatal(err)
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

	t.Run("Upload", func(t *testing.T) { testUpload(t, s) })
	t.Run("CompleteUpload", func(t *testing.T) { testCompleteUpload(t, s) })
	t.Run("ConcurrentCompletion", func(t *testing.T) { testConcurrentCompletion(t, s) })
	t.Run("WriteDuringCompletion", func(t *testing.T) { testWriteDuringCompletion(t, s) })
	t.Run("ConcurrentParts", func(t *testing.T) { testConcurrentParts(t, s) })

	t.Run("CreateExisting", func(t *testing.T) {
		if err := s.CreateBucket(ctx, "bkt"); !errors.Is(err, s3api.ErrBucketAlreadyOwnedByYou) {
			t.Errorf("CreateBucket: %v", err)
		}
		check(t, s)
	})

	t.Run("Reopen", func(t *testing.T) {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s := open(t)
		check(t, s)
		if parts, err := s.AbortUpload(ctx, "bkt", "k", uploadID(0)); err != nil || !reflect.DeepEqual(parts, []*s3api.PartMetadata{newPart(7, "kept")}) {
			t.Errorf("AbortUpload of an older upload: %v, %v", parts, err)
		}
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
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
		_, putErr := s.PutPart(ctx, bucket, key, uploadID, newPart(1, "x"))
		_, listErr := s.ListParts(ctx, bucket, key, uploadID, 0, 1)
		_, abortErr := s.AbortUpload(ctx, bucket, key, uploadID)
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

	put := func(upload, number int, etag string, want *s3api.PartMetadata) {
		t.Helper()
		if got, err := s.PutPart(ctx, "bkt", keys[upload], uploadID(upload), newPart(number, etag)); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("PutPart(%d) replaced %v, %v; want %v", number, got, err, want)
		}
	}
	put(0, 7, "kept", nil)
	for _, number := range []int{10000, 2, 1, 10} {
		put(1, number, "old", nil)
	}
	put(1, 2, "new", newPart(2, "old"))
	put(1, 2, "newer", newPart(2, "new"))

	want := []*s3api.PartMetadata{newPart(1, "old"), newPart(2, "newer"), newPart(10, "old"), newPart(10000, "old")}
	for _, tt := range []struct {
		after, limit int
		want         []*s3api.PartMetadata
	}{{0, 9, want}, {0, 4, want}, {0, 3, want[:3]}, {1, 2, want[1:3]}, {3, 1, want[2:3]}, {9999, 9, want[3:]}, {10000, 9, nil}, {math.MaxInt32, 9, nil}} {
		if got, err := s.ListParts(ctx, "bkt", "k", uploadID(1), tt.after, tt.limit); err != nil || len(got) != len(tt.want) || len(got) > 0 && !reflect.DeepEqual(got, tt.want) {
			t.Errorf("ListParts after %d, limit %d = %v, %v", tt.after, tt.limit, got, err)
		}
	}
	if got, err := s.AbortUpload(ctx, "bkt", "k", uploadID(1)); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("AbortUpload = %v, %v", got, err)
	}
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

// Every part must come back exactly once: when it is replaced, when the upload
// ends, or because it was refused. Otherwise its data would never be deleted.
func testConcurrentParts(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for round := range 5 {
		id := uploadID(100 + round)
		if err := s.CreateUpload(ctx, "bkt2", "parts", id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		returned := make(map[string]int)
		add := func(parts ...*s3api.PartMetadata) {
			mu.Lock()
			defer mu.Unlock()
			for _, part := range parts {
				returned[part.ETag]++
			}
		}
		const writers, writes = 8, 10
		started := make(chan struct{}, writers*writes)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				for j := range writes {
					part := newPart(1+j%2, fmt.Sprintf("%d-%d", i, j))
					replaced, err := s.PutPart(ctx, "bkt2", "parts", id, part)
					switch {
					case errors.Is(err, s3api.ErrNoSuchUpload):
						add(part)
					case err != nil:
						t.Errorf("PutPart: %v", err)
					case replaced != nil:
						add(replaced)
					}
					started <- struct{}{}
				}
			})
		}
		for range writers * writes / 2 {
			<-started
		}
		parts, err := s.AbortUpload(ctx, "bkt2", "parts", id)
		if err != nil {
			t.Errorf("AbortUpload: %v", err)
		}
		add(parts...)
		wg.Wait()
		if len(returned) != writers*writes {
			t.Errorf("%d of %d parts came back", len(returned), writers*writes)
		}
		for etag, times := range returned {
			if times != 1 {
				t.Errorf("part %s came back %d times", etag, times)
			}
		}
	}
}

func testCompleteUpload(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	id := uploadID(200)
	if err := s.CreateUpload(ctx, "bkt2", "done", id, newUpload("")); err != nil {
		t.Fatal(err)
	}
	for _, number := range []int{3, 1, 20} {
		if _, err := s.PutPart(ctx, "bkt2", "done", id, newPart(number, "part")); err != nil {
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
	if _, err := s.PutPart(ctx, "bkt2", "done", id, newPart(1, "late")); !errors.Is(err, s3api.ErrNoSuchUpload) {
		t.Errorf("PutPart after CompleteUpload: %v", err)
	}
	// The parts must be gone too, and not come back with the ID.
	if err := s.CreateUpload(ctx, "bkt2", "done", id, newUpload("")); err != nil {
		t.Fatal(err)
	}
	if parts, err := s.AbortUpload(ctx, "bkt2", "done", id); err != nil || len(parts) != 0 {
		t.Errorf("CompleteUpload left the parts %v, %v", parts, err)
	}
}

// Of all that ends an upload, only one may succeed, and it must have all parts
// that were accepted.
func testConcurrentCompletion(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for round := range 10 {
		id, key := uploadID(300+round), fmt.Sprintf("race%d", round)
		if err := s.CreateUpload(ctx, "bkt2", key, id, newUpload("")); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		accepted, seen, ended := 0, 0, 0
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				if _, err := s.PutPart(ctx, "bkt2", key, id, newPart(i+1, "part")); err == nil {
					mu.Lock()
					accepted++
					mu.Unlock()
				} else if !errors.Is(err, s3api.ErrNoSuchUpload) {
					t.Errorf("PutPart: %v", err)
				}
			})
		}
		end := func(parts int, err error) {
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ended++
				seen = parts
			} else if !errors.Is(err, s3api.ErrNoSuchUpload) {
				t.Errorf("end of the upload: %v", err)
			}
		}
		for range 3 {
			wg.Go(func() {
				parts := 0
				err := s.CompleteUpload(ctx, "bkt2", key, id, func(got []*s3api.PartMetadata, _ *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
					parts = len(got)
					return NewObject("done"), nil
				})
				end(parts, err)
			})
			wg.Go(func() {
				parts, err := s.AbortUpload(ctx, "bkt2", key, id)
				end(len(parts), err)
			})
		}
		wg.Wait()
		if ended != 1 || seen != accepted {
			t.Errorf("the upload ended %d times, with %d of %d parts", ended, seen, accepted)
		}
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
		if _, err := s.PutPart(ctx, "bkt2", key, id, newPart(1, "part")); err != nil {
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
	parts, _, err := complete("during1", id, NewObject("done"), func() { _, putErr = s.PutPart(ctx, "bkt2", "during1", id, newPart(2, "part")) })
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
