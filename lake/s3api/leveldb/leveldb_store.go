// Package leveldb keeps metadata in LevelDB, a database embedded in the
// gateway. Only one process can open it, so it fits a single gateway.
package leveldb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"

	"github.com/omninguyen/lakestore/lake/s3api"
)

func init() {
	s3api.RegisterMetadataStore("leveldb", func(config json.RawMessage) (s3api.MetadataStore, error) {
		var c struct {
			Dir string `json:"dir"`
		}
		if config != nil {
			dec := json.NewDecoder(bytes.NewReader(config))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&c); err != nil {
				return nil, err
			}
		}
		if c.Dir == "" {
			return nil, errors.New("no dir in the configuration")
		}
		return openStore(c.Dir)
	})
}

type store struct {
	storage storage.Storage
	db      *leveldb.DB
	mu      sync.RWMutex // writes that depend on what they read exclude all others
}

// LevelDB does not wait for the disk by default.
var durable = &opt.WriteOptions{Sync: true}

// openStore opens the store in the directory dir, and creates it if there is
// none.
func openStore(dir string) (s3api.MetadataStore, error) {
	files, err := storage.OpenFile(dir, false)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", dir, err)
	}
	s, err := newStore(files)
	if err != nil {
		files.Close()
		return nil, fmt.Errorf("%s: %w", dir, err)
	}
	return s, nil
}

func newStore(files storage.Storage) (*store, error) {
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
	return &store{storage: files, db: db}, nil
}

func (s *store) Close() error {
	return errors.Join(s.db.Close(), s.storage.Close())
}

func bucketKey(bucket string) []byte {
	return []byte("bucket/" + bucket)
}

// objectKey is unambiguous because bucket names cannot contain a slash.
func objectKey(bucket, key string) []byte {
	return []byte("object/" + bucket + "/" + key)
}

func (s *store) CreateBucket(_ context.Context, bucket string) error {
	value, err := json.Marshal(s3api.BucketMetadata{Created: time.Now().UTC()})
	if err != nil {
		return err
	}
	// Not a LevelDB transaction: those are slow, and one that fails can block
	// all later writes.
	s.mu.Lock()
	defer s.mu.Unlock()
	switch err := s.checkBucket(bucket); err {
	case nil:
		return s3api.ErrBucketAlreadyOwnedByYou
	case s3api.ErrNoSuchBucket:
	default:
		return err
	}
	return s.db.Put(bucketKey(bucket), value, durable)
}

func (s *store) PutObject(ctx context.Context, bucket, key string, object *s3api.ObjectMetadata, check func(current *s3api.ObjectMetadata) error) error {
	if err := s.checkBucket(bucket); err != nil {
		return err
	}
	value, err := json.Marshal(object)
	if err != nil {
		return err
	}
	if check == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
	} else {
		s.mu.Lock()
		defer s.mu.Unlock()
		current, err := s.GetObject(ctx, bucket, key)
		if err != nil && err != s3api.ErrNoSuchKey {
			return err
		}
		if err := check(current); err != nil {
			return err
		}
	}
	return s.db.Put(objectKey(bucket, key), value, durable)
}

func (s *store) GetObject(_ context.Context, bucket, key string) (*s3api.ObjectMetadata, error) {
	value, err := s.db.Get(objectKey(bucket, key), nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		if err := s.checkBucket(bucket); err != nil {
			return nil, err
		}
		return nil, s3api.ErrNoSuchKey
	}
	if err != nil {
		return nil, err
	}
	object := new(s3api.ObjectMetadata)
	if err := json.Unmarshal(value, object); err != nil {
		return nil, fmt.Errorf("metadata of %s/%s: %w", bucket, key, err)
	}
	return object, nil
}

func (s *store) checkBucket(bucket string) error {
	exists, err := s.db.Has(bucketKey(bucket), nil)
	if err == nil && !exists {
		return s3api.ErrNoSuchBucket
	}
	return err
}
