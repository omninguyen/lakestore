package s3api

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
)

// ObjectMetadata is everything the gateway knows about an object but its data.
type ObjectMetadata struct {
	Size         int64             `json:"size"`
	ETag         string            `json:"etag"` // without quotes
	LastModified time.Time         `json:"lastModified"`
	Headers      map[string]string `json:"headers,omitempty"`      // such as Content-Type
	UserMetadata map[string]string `json:"userMetadata,omitempty"` // names without x-amz-meta-
	Chunks       []Chunk           `json:"chunks,omitempty"`       // in the order of the data
}

// Chunk is a part of an object's data, stored as one file on a volume server.
type Chunk struct {
	FileID string `json:"fid"`
	Size   int64  `json:"size"`
}

type bucketMetadata struct {
	Created time.Time `json:"created"`
}

// MetadataStore keeps the metadata of buckets and objects in LevelDB. Only one
// process can open it at a time.
//
// Object keys sort like S3 lists them, by their bytes. Nothing here relies on
// more than an ordered key-value store, so that a distributed one can take over
// with the same keys and values.
type MetadataStore struct {
	storage storage.Storage
	db      *leveldb.DB
	mu      sync.Mutex // for writes that depend on what they read
}

// LevelDB does not wait for the disk by default.
var durable = &opt.WriteOptions{Sync: true}

// OpenMetadataStore opens the store in the directory dir, and creates it if
// there is none.
func OpenMetadataStore(dir string) (*MetadataStore, error) {
	files, err := storage.OpenFile(dir, false)
	if err != nil {
		return nil, fmt.Errorf("open metadata store %s: %w", dir, err)
	}
	s, err := newMetadataStore(files)
	if err != nil {
		files.Close()
		return nil, fmt.Errorf("open metadata store %s: %w", dir, err)
	}
	return s, nil
}

func newMetadataStore(files storage.Storage) (*MetadataStore, error) {
	// The sizes are those of SeaweedFS. The filter saves reading the disk for
	// keys that do not exist.
	db, err := leveldb.Open(&journalGuard{Storage: files}, &opt.Options{
		BlockCacheCapacity: 32 << 20,
		WriteBuffer:        16 << 20,
		Filter:             filter.NewBloomFilter(8),
	})
	if err != nil {
		return nil, err
	}
	return &MetadataStore{storage: files, db: db}, nil
}

func (s *MetadataStore) Close() error {
	return errors.Join(s.db.Close(), s.storage.Close())
}

func bucketKey(bucket string) []byte {
	return []byte("bucket/" + bucket)
}

// objectKey is unambiguous because bucket names cannot contain a slash.
func objectKey(bucket, key string) []byte {
	return []byte("object/" + bucket + "/" + key)
}

// CreateBucket adds a bucket. It does nothing if the bucket exists.
func (s *MetadataStore) CreateBucket(bucket string) error {
	if !validBucketName(bucket) {
		return errInvalidBucketName
	}
	value, err := json.Marshal(bucketMetadata{Created: time.Now().UTC()})
	if err != nil {
		return err
	}
	// Not a LevelDB transaction: those are slow, and one that fails can block
	// all later writes.
	s.mu.Lock()
	defer s.mu.Unlock()
	exists, err := s.db.Has(bucketKey(bucket), nil)
	if err != nil || exists {
		return err
	}
	return s.db.Put(bucketKey(bucket), value, durable)
}

// PutObject adds an object, or replaces the one with the same key.
func (s *MetadataStore) PutObject(bucket, key string, object *ObjectMetadata) error {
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
	if err := s.checkBucket(bucket); err != nil {
		return err
	}
	value, err := json.Marshal(object)
	if err != nil {
		return err
	}
	return s.db.Put(objectKey(bucket, key), value, durable)
}

// GetObject returns NoSuchBucket or NoSuchKey if there is no such object.
func (s *MetadataStore) GetObject(bucket, key string) (*ObjectMetadata, error) {
	value, err := s.db.Get(objectKey(bucket, key), nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		if err := s.checkBucket(bucket); err != nil {
			return nil, err
		}
		return nil, errNoSuchKey
	}
	if err != nil {
		return nil, err
	}
	object := new(ObjectMetadata)
	if err := json.Unmarshal(value, object); err != nil {
		return nil, fmt.Errorf("metadata of %s/%s: %w", bucket, key, err)
	}
	return object, nil
}

func (s *MetadataStore) checkBucket(bucket string) error {
	exists, err := s.db.Has(bucketKey(bucket), nil)
	if err == nil && !exists {
		return errNoSuchBucket
	}
	return err
}
