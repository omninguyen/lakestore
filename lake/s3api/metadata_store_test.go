package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// memoryStore is a store for the tests of this package. They cannot use those
// for real databases, whose packages import this one.
type memoryStore map[string]map[string]*ObjectMetadata

func (s memoryStore) CreateBucket(_ context.Context, bucket string) error {
	if s[bucket] != nil {
		return ErrBucketAlreadyOwnedByYou
	}
	s[bucket] = make(map[string]*ObjectMetadata)
	return nil
}

func (s memoryStore) PutObject(_ context.Context, bucket, key string, object *ObjectMetadata, check func(*ObjectMetadata) error) error {
	if s[bucket] == nil {
		return ErrNoSuchBucket
	}
	if check != nil {
		if err := check(s[bucket][key]); err != nil {
			return err
		}
	}
	s[bucket][key] = object
	return nil
}

func (s memoryStore) GetObject(_ context.Context, bucket, key string) (*ObjectMetadata, error) {
	if s[bucket] == nil {
		return nil, ErrNoSuchBucket
	}
	if object, ok := s[bucket][key]; ok {
		return object, nil
	}
	return nil, ErrNoSuchKey
}

func (memoryStore) Close() error { return nil }

func init() {
	RegisterMetadataStore("memory", func(config json.RawMessage) (MetadataStore, error) {
		if string(config) == `"broken"` {
			return nil, errors.New("disk on fire")
		}
		return memoryStore{}, nil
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
}
