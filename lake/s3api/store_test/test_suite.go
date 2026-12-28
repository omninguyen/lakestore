// Package store_test holds the tests that every metadata store must pass.
package store_test

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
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
			if err := s.PutObject(ctx, "bkt", key, NewObject(etag)); err != nil {
				t.Fatalf("PutObject(%q): %v", key, err)
			}
		}
	}
	empty := &s3api.ObjectMetadata{ETag: "e", LastModified: NewObject("").LastModified}
	if err := s.PutObject(ctx, "bkt", "empty", empty); err != nil {
		t.Fatal(err)
	}
	// The metadata of a large object is larger than some databases accept.
	large := NewObject("large")
	large.Chunks = make([]s3api.Chunk, 10000)
	large.Size = 10000 * 8 << 20
	for i := range large.Chunks {
		large.Chunks[i] = s3api.Chunk{FileID: fmt.Sprintf("%d,01637037d6", i), Size: 8 << 20}
	}
	if err := s.PutObject(ctx, "bkt", "large", large); err != nil {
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
		if err := s.PutObject(ctx, "other", "k", NewObject("")); !errors.Is(err, s3api.ErrNoSuchBucket) {
			t.Errorf("PutObject in a missing bucket: %v", err)
		}
	})

	t.Run("Concurrent", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				if err := s.CreateBucket(ctx, "shared"); err != nil {
					t.Errorf("CreateBucket: %v", err)
				}
				own, etag := fmt.Sprint("own", i), fmt.Sprint(i)
				for _, key := range []string{own, "same"} {
					if err := s.PutObject(ctx, "shared", key, NewObject(etag)); err != nil {
						t.Errorf("PutObject(%q): %v", key, err)
					}
				}
				if got, err := s.GetObject(ctx, "shared", own); err != nil || got.ETag != etag {
					t.Errorf("GetObject(%q) after writing it: %v, %v", own, got, err)
				}
			})
		}
		wg.Wait()
		if _, err := s.GetObject(ctx, "shared", "same"); err != nil {
			t.Error(err)
		}
	})

	t.Run("CreateExisting", func(t *testing.T) {
		if err := s.CreateBucket(ctx, "bkt"); err != nil {
			t.Fatal(err)
		}
		check(t, s)
	})

	t.Run("Reopen", func(t *testing.T) {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s := open(t)
		check(t, s)
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
}
