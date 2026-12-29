package leveldb

import (
	"context"
	"encoding/json"
	"hash/maphash"

	"github.com/omninguyen/lakestore/lake/s3api"
)

func tableBucketKey(name string) []byte {
	return []byte("tablebucket/" + name)
}

// lockTables excludes other writes to a table bucket until unlock is called.
func (s *store) lockTables(bucket string) (unlock func()) {
	lock := &s.tableBuckets[maphash.String(s.seed, bucket)%uint64(len(s.tableBuckets))]
	lock.Lock()
	return lock.Unlock
}

func (s *store) CreateTableBucket(_ context.Context, bucket *s3api.TableBucketMetadata) error {
	value, err := json.Marshal(bucket)
	if err != nil {
		return err
	}
	defer s.lockTables(bucket.Name)()
	switch err := s.checkTableBucket(bucket.Name); err {
	case nil:
		return s3api.ErrTableBucketExists
	case s3api.ErrNoSuchTableBucket:
	default:
		return err
	}
	return s.db.Put(tableBucketKey(bucket.Name), value, durable)
}

func (s *store) GetTableBucket(_ context.Context, name string) (*s3api.TableBucketMetadata, error) {
	bucket, err := get[s3api.TableBucketMetadata](s, tableBucketKey(name))
	if err == nil && bucket == nil {
		err = s3api.ErrNoSuchTableBucket
	}
	if err != nil {
		return nil, err
	}
	bucket.Name = name
	return bucket, nil
}

func (s *store) ListTableBuckets(_ context.Context, prefix, after string, limit int) ([]*s3api.TableBucketMetadata, error) {
	return list(s, "tablebucket/", prefix, after, limit, func(bucket *s3api.TableBucketMetadata, name string) { bucket.Name = name })
}

func (s *store) DeleteTableBucket(_ context.Context, name string) error {
	defer s.lockTables(name)()
	if err := s.checkTableBucket(name); err != nil {
		return err
	}
	return s.db.Delete(tableBucketKey(name), durable)
}

func (s *store) checkTableBucket(name string) error {
	exists, err := s.db.Has(tableBucketKey(name), nil)
	if err == nil && !exists {
		return s3api.ErrNoSuchTableBucket
	}
	return err
}
