package s3api

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"
)

// MetadataStore keeps the metadata of buckets and objects in a database. Each
// kind of database has its own package below this one, whose tests run those of
// the package store_test.
//
// S3 is strongly consistent, so every store must be: once a write returns, it
// survives a crash and all gateways see it. Keys are arbitrary UTF-8 and differ
// if any byte does.
type MetadataStore interface {
	// CreateBucket adds a bucket. It returns ErrBucketAlreadyOwnedByYou if the
	// bucket exists.
	CreateBucket(ctx context.Context, bucket string) error
	// PutObject adds an object, or replaces the one with the same key. It
	// returns ErrNoSuchBucket if there is no such bucket.
	//
	// If check is not nil, it gets the current object, or nil if there is none,
	// and an error from it is returned instead of writing. No other write to
	// the key may come in between. A store may call check more than once.
	//
	// After an error other than ErrNoSuchBucket and those from check, the
	// object may have been written.
	PutObject(ctx context.Context, bucket, key string, object *ObjectMetadata, check func(current *ObjectMetadata) error) error
	// GetObject returns ErrNoSuchBucket or ErrNoSuchKey if there is no such
	// object.
	GetObject(ctx context.Context, bucket, key string) (*ObjectMetadata, error)
	Close() error
}

// ObjectMetadata is everything the gateway knows about an object but its data.
// Databases store it as JSON, so that it can be copied from one to another.
type ObjectMetadata struct {
	Size         int64             `json:"size"`
	ETag         string            `json:"etag"` // without quotes
	LastModified time.Time         `json:"lastModified"`
	Headers      map[string]string `json:"headers,omitempty"`      // such as Content-Type
	UserMetadata map[string]string `json:"userMetadata,omitempty"` // names without x-amz-meta-
	Checksum     *Checksum         `json:"checksum,omitempty"`
	Chunks       []Chunk           `json:"chunks,omitempty"` // in the order of the data
}

// Chunk is a part of an object's data, stored as one file on a volume server.
type Chunk struct {
	FileID string `json:"fid"`
	Size   int64  `json:"size"`
}

// BucketMetadata is what the gateway knows about a bucket, stored as JSON too.
type BucketMetadata struct {
	Created time.Time `json:"created"`
}

// OpenStoreFunc opens a metadata store. Its argument is the section of the
// metadata configuration for this kind of database, or nil if there is none.
type OpenStoreFunc func(config json.RawMessage) (MetadataStore, error)

var metadataStores = make(map[string]OpenStoreFunc)

// RegisterMetadataStore makes a kind of database available under a name. The
// packages of the databases call it from init, so a program supports those it
// imports.
func RegisterMetadataStore(name string, open OpenStoreFunc) {
	if _, ok := metadataStores[name]; ok || name == "store" {
		panic("s3api: cannot register metadata store " + name)
	}
	metadataStores[name] = open
}

// OpenMetadataStore opens the store that the configuration file at path
// selects. The file has a section for each database, for example:
//
//	{"store": "leveldb", "leveldb": {"dir": "/var/lib/lakestore"}}
func OpenMetadataStore(path string) (MetadataStore, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("metadata configuration: %w", err)
	}
	var name string
	var sections map[string]json.RawMessage
	if err = json.Unmarshal(data, &sections); err == nil && sections["store"] != nil {
		err = json.Unmarshal(sections["store"], &name)
	}
	if err != nil {
		return nil, fmt.Errorf("metadata configuration %s: %w", path, err)
	}
	open, ok := metadataStores[name]
	if !ok {
		return nil, fmt.Errorf("metadata configuration %s: store is %q, but this program supports: %s",
			path, name, strings.Join(slices.Sorted(maps.Keys(metadataStores)), ", "))
	}
	store, err := open(sections[name])
	if err != nil {
		return nil, fmt.Errorf("open metadata store %s: %w", name, err)
	}
	return checkedStore{store}, nil
}

// checkedStore keeps invalid metadata out, whatever the database.
type checkedStore struct {
	MetadataStore
}

func (s checkedStore) CreateBucket(ctx context.Context, bucket string) error {
	if !validBucketName(bucket) {
		return errInvalidBucketName
	}
	return s.MetadataStore.CreateBucket(ctx, bucket)
}

func (s checkedStore) PutObject(ctx context.Context, bucket, key string, object *ObjectMetadata, check func(current *ObjectMetadata) error) error {
	if err := checkKey(key); err != nil {
		return err
	}
	size := int64(0)
	for _, chunk := range object.Chunks {
		size += chunk.Size
	}
	if size != object.Size {
		return fmt.Errorf("the chunks hold %d bytes, but the object has %d", size, object.Size)
	}
	return s.MetadataStore.PutObject(ctx, bucket, key, object, check)
}
