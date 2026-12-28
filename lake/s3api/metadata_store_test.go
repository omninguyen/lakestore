package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// memoryStore is a store for the tests of this package. They cannot use those
// for real databases, whose packages import this one.
type memoryStore struct {
	mu      sync.Mutex
	buckets map[string]map[string]*ObjectMetadata
	uploads map[[3]string]*memoryUpload // by bucket, key and ID
}

type memoryUpload struct {
	metadata *UploadMetadata
	parts    map[int]*PartMetadata
}

func newMemoryStore() *memoryStore {
	return &memoryStore{buckets: map[string]map[string]*ObjectMetadata{}, uploads: map[[3]string]*memoryUpload{}}
}

func (s *memoryStore) CreateBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] != nil {
		return ErrBucketAlreadyOwnedByYou
	}
	s.buckets[bucket] = make(map[string]*ObjectMetadata)
	return nil
}

func (s *memoryStore) PutObject(_ context.Context, bucket, key string, object *ObjectMetadata, check func(*ObjectMetadata) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return ErrNoSuchBucket
	}
	if check != nil {
		if err := check(s.buckets[bucket][key]); err != nil {
			return err
		}
	}
	s.buckets[bucket][key] = object
	return nil
}

func (s *memoryStore) GetObject(_ context.Context, bucket, key string) (*ObjectMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return nil, ErrNoSuchBucket
	}
	if object, ok := s.buckets[bucket][key]; ok {
		return object, nil
	}
	return nil, ErrNoSuchKey
}

func (s *memoryStore) CreateUpload(_ context.Context, bucket, key, uploadID string, upload *UploadMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return ErrNoSuchBucket
	}
	s.uploads[[3]string{bucket, key, uploadID}] = &memoryUpload{upload, map[int]*PartMetadata{}}
	return nil
}

func (s *memoryStore) upload(bucket, key, uploadID string) (*memoryUpload, error) {
	if s.buckets[bucket] == nil {
		return nil, ErrNoSuchBucket
	}
	if upload := s.uploads[[3]string{bucket, key, uploadID}]; upload != nil {
		return upload, nil
	}
	return nil, ErrNoSuchUpload
}

func (s *memoryStore) GetUpload(_ context.Context, bucket, key, uploadID string) (*UploadMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return nil, err
	}
	return upload.metadata, nil
}

func (s *memoryStore) PutPart(_ context.Context, bucket, key, uploadID string, part *PartMetadata) (*PartMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return nil, err
	}
	replaced := upload.parts[part.Number]
	upload.parts[part.Number] = part
	return replaced, nil
}

func (s *memoryStore) CompleteUpload(_ context.Context, bucket, key, uploadID string, complete func([]*PartMetadata, *ObjectMetadata) (*ObjectMetadata, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return err
	}
	object, err := complete(upload.list(), s.buckets[bucket][key])
	if err != nil {
		return err
	}
	delete(s.uploads, [3]string{bucket, key, uploadID})
	s.buckets[bucket][key] = object
	return nil
}

func (s *memoryStore) AbortUpload(_ context.Context, bucket, key, uploadID string) ([]*PartMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return nil, err
	}
	delete(s.uploads, [3]string{bucket, key, uploadID})
	return upload.list(), nil
}

func (s *memoryStore) ListParts(_ context.Context, bucket, key, uploadID string, after, limit int) ([]*PartMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return nil, err
	}
	parts := slices.DeleteFunc(upload.list(), func(part *PartMetadata) bool { return part.Number <= after })
	return parts[:min(limit, len(parts))], nil
}

func (u *memoryUpload) list() []*PartMetadata {
	return slices.SortedFunc(maps.Values(u.parts), func(a, b *PartMetadata) int { return a.Number - b.Number })
}

func (*memoryStore) Close() error { return nil }

func init() {
	RegisterMetadataStore("memory", func(config json.RawMessage) (MetadataStore, error) {
		if string(config) == `"broken"` {
			return nil, errors.New("disk on fire")
		}
		return newMemoryStore(), nil
	})
}

// metadataConfig writes a metadata configuration and returns its path.
func metadataConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "metadata.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOpenMetadataStore(t *testing.T) {
	for _, tt := range []struct {
		config, want string // want is empty if the store must open
	}{
		{`{"store": "memory"}`, ""},
		{`{"store": "memory", "memory": {}, "other": {"password": "hush"}}`, ""},
		{`{"store": "memory", "memory": "broken"}`, "open metadata store memory: disk on fire"},
		{`{"store": "other", "other": {"password": "hush"}}`, `store is "other", but this program supports: memory`},
		{`{"memory": {}}`, `store is ""`},
		{`{"store": 1}`, "cannot unmarshal"},
		{`{"store": "memory"`, "unexpected end"},
		{`{"store": "memory"} {}`, "after top-level value"},
	} {
		s, err := OpenMetadataStore(metadataConfig(t, tt.config))
		if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("%s: %v, want %q", tt.config, err, tt.want)
		}
		if err == nil {
			s.Close()
		} else if strings.Contains(err.Error(), "hush") {
			t.Errorf("%s: the error tells the password: %v", tt.config, err)
		}
	}
	if _, err := OpenMetadataStore(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing file: %v", err)
	}
}

func TestRegisterMetadataStoreTwice(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("a second store took the name of the first")
		}
	}()
	RegisterMetadataStore("memory", nil)
}

func TestOpenedStoreRejectsInvalidMetadata(t *testing.T) {
	ctx := t.Context()
	s, err := OpenMetadataStore(metadataConfig(t, `{"store": "memory"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CreateBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket(ctx, "a/b"); !errors.Is(err, errInvalidBucketName) {
		t.Errorf("CreateBucket(a/b): %v", err)
	}
	object := &ObjectMetadata{Size: 3, Chunks: []Chunk{{"1,a", 2}, {"2,b", 1}}}
	if err := s.PutObject(ctx, "bkt", strings.Repeat("k", maxKeyLength+1), object, nil); !errors.Is(err, errKeyTooLong) {
		t.Errorf("PutObject with a long key: %v", err)
	}
	if err := s.PutObject(ctx, "bkt", "short", &ObjectMetadata{Size: 3, Chunks: object.Chunks[:1]}, nil); err == nil {
		t.Error("PutObject accepted an object with missing data")
	}
	if _, err := s.GetObject(ctx, "bkt", "short"); !errors.Is(err, ErrNoSuchKey) {
		t.Errorf("GetObject after a rejected PutObject: %v", err)
	}
	if err := s.PutObject(ctx, "bkt", "k", object, nil); err != nil {
		t.Errorf("PutObject: %v", err)
	}

	id := newUploadID(testModified)
	if err := s.CreateUpload(ctx, "bkt", "../k", id, &UploadMetadata{}); !errors.Is(err, errInvalidURI) {
		t.Errorf("CreateUpload with a key outside the bucket: %v", err)
	}
	if err := s.CreateUpload(ctx, "bkt", "k", id, &UploadMetadata{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutPart(ctx, "bkt", "k", id, &PartMetadata{Number: 1, Size: 3, Chunks: object.Chunks[:1]}); err == nil {
		t.Error("PutPart accepted a part with missing data")
	}
	if _, err := s.PutPart(ctx, "bkt", "k", id, &PartMetadata{Number: 1, Size: 3, Chunks: object.Chunks}); err != nil {
		t.Errorf("PutPart: %v", err)
	}
	for size, ok := range map[int64]bool{2: false, 3: true} {
		err := s.CompleteUpload(ctx, "bkt", "k", id, func([]*PartMetadata, *ObjectMetadata) (*ObjectMetadata, error) {
			return &ObjectMetadata{Size: size, Chunks: object.Chunks}, nil
		})
		if (err == nil) != ok {
			t.Errorf("CompleteUpload with size %d: %v", size, err)
		}
	}
}
