// Package leveldb keeps metadata in LevelDB, a database embedded in the
// gateway. Only one process can open it, so it fits a single gateway.
package leveldb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
	"github.com/syndtr/goleveldb/leveldb/util"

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
	parts   sync.Mutex   // except those of parts, which only exclude each other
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

// uploadKey sorts by key and then by upload ID, which has only hex digits.
func uploadKey(bucket, key, uploadID string) []byte {
	return []byte("upload/" + bucket + "/" + strings.ReplaceAll(key, "\x00", "\x00\xff") + "\x00" + uploadID)
}

func partKey(uploadID string, number int) []byte {
	return fmt.Appendf(nil, "part/%s/%05d", uploadID, number)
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
	object, err := get[s3api.ObjectMetadata](s, objectKey(bucket, key))
	if err == nil && object == nil {
		err = cmp.Or(s.checkBucket(bucket), error(s3api.ErrNoSuchKey))
	}
	return object, err
}

func (s *store) CreateUpload(_ context.Context, bucket, key, uploadID string, upload *s3api.UploadMetadata) error {
	if err := s.checkBucket(bucket); err != nil {
		return err
	}
	value, err := json.Marshal(upload)
	if err != nil {
		return err
	}
	return s.db.Put(uploadKey(bucket, key, uploadID), value, durable)
}

func (s *store) GetUpload(_ context.Context, bucket, key, uploadID string) (*s3api.UploadMetadata, error) {
	upload, err := get[s3api.UploadMetadata](s, uploadKey(bucket, key, uploadID))
	if err == nil && upload == nil {
		err = cmp.Or(s.checkBucket(bucket), error(s3api.ErrNoSuchUpload))
	}
	return upload, err
}

func (s *store) PutPart(ctx context.Context, bucket, key, uploadID string, part *s3api.PartMetadata) (*s3api.PartMetadata, error) {
	value, err := json.Marshal(part)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.parts.Lock()
	defer s.parts.Unlock()
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return nil, err
	}
	replaced, err := get[s3api.PartMetadata](s, partKey(uploadID, part.Number))
	if err != nil {
		return nil, err
	}
	if err := s.db.Put(partKey(uploadID, part.Number), value, durable); err != nil {
		return nil, err
	}
	return replaced, nil
}

func (s *store) CompleteUpload(ctx context.Context, bucket, key, uploadID string, complete func([]*s3api.PartMetadata, *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return err
	}
	parts, err := s.listParts(uploadID, 0, math.MaxInt)
	if err != nil {
		return err
	}
	current, err := s.GetObject(ctx, bucket, key)
	if err != nil && err != s3api.ErrNoSuchKey {
		return err
	}
	object, err := complete(parts, current)
	if err != nil {
		return err
	}
	value, err := json.Marshal(object)
	if err != nil {
		return err
	}
	batch := endUpload(bucket, key, uploadID, parts)
	batch.Put(objectKey(bucket, key), value)
	return s.db.Write(batch, durable)
}

func (s *store) AbortUpload(ctx context.Context, bucket, key, uploadID string) ([]*s3api.PartMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return nil, err
	}
	parts, err := s.listParts(uploadID, 0, math.MaxInt)
	if err != nil {
		return nil, err
	}
	if err := s.db.Write(endUpload(bucket, key, uploadID, parts), durable); err != nil {
		return nil, err
	}
	return parts, nil
}

func (s *store) ListParts(ctx context.Context, bucket, key, uploadID string, after, limit int) ([]*s3api.PartMetadata, error) {
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return nil, err
	}
	return s.listParts(uploadID, after, limit)
}

func (s *store) listParts(uploadID string, after, limit int) ([]*s3api.PartMetadata, error) {
	var parts []*s3api.PartMetadata
	keys := util.BytesPrefix([]byte("part/" + uploadID + "/"))
	keys.Start = partKey(uploadID, after+1)
	iter := s.db.NewIterator(keys, nil)
	defer iter.Release()
	for len(parts) < limit && iter.Next() {
		part, err := decode[s3api.PartMetadata](iter.Key(), iter.Value())
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	return parts, iter.Error()
}

// endUpload returns a batch that removes an upload and its parts.
func endUpload(bucket, key, uploadID string, parts []*s3api.PartMetadata) *leveldb.Batch {
	batch := new(leveldb.Batch)
	batch.Delete(uploadKey(bucket, key, uploadID))
	for _, part := range parts {
		batch.Delete(partKey(uploadID, part.Number))
	}
	return batch
}

// get returns the record with this key, or nil if there is none.
func get[T any](s *store, key []byte) (*T, error) {
	value, err := s.db.Get(key, nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decode[T](key, value)
}

func decode[T any](key, value []byte) (*T, error) {
	record := new(T)
	if err := json.Unmarshal(value, record); err != nil {
		return nil, fmt.Errorf("record %q: %w", key, err)
	}
	return record, nil
}

func (s *store) checkBucket(bucket string) error {
	exists, err := s.db.Has(bucketKey(bucket), nil)
	if err == nil && !exists {
		return s3api.ErrNoSuchBucket
	}
	return err
}
