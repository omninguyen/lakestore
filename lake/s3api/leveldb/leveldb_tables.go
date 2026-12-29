package leveldb

import (
	"cmp"
	"context"
	"encoding/json"
	"hash/maphash"

	"github.com/omninguyen/lakestore/lake/s3api"
)

func tableBucketKey(name string) []byte {
	return []byte("tablebucket/" + name)
}

// namespaceKey is unambiguous because no name can have a slash.
func namespaceKey(bucket, name string) []byte {
	return []byte("namespace/" + bucket + "/" + name)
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

func (s *store) DeleteTableBucket(ctx context.Context, name string) error {
	defer s.lockTables(name)()
	switch namespaces, err := s.ListNamespaces(ctx, name, "", "", 1); {
	case err != nil:
		return err
	case len(namespaces) > 0:
		return s3api.ErrTableBucketNotEmpty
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

func (s *store) CreateNamespace(ctx context.Context, bucket string, namespace *s3api.NamespaceMetadata) error {
	value, err := json.Marshal(namespace)
	if err != nil {
		return err
	}
	defer s.lockTables(bucket)()
	switch _, err := s.GetNamespace(ctx, bucket, namespace.Name); err {
	case nil:
		return s3api.ErrNamespaceExists
	case s3api.ErrNoSuchNamespace:
	default:
		return err
	}
	return s.db.Put(namespaceKey(bucket, namespace.Name), value, durable)
}

func (s *store) GetNamespace(_ context.Context, bucket, name string) (*s3api.NamespaceMetadata, error) {
	namespace, err := get[s3api.NamespaceMetadata](s, namespaceKey(bucket, name))
	if err == nil && namespace == nil {
		err = cmp.Or(s.checkTableBucket(bucket), error(s3api.ErrNoSuchNamespace))
	}
	if err != nil {
		return nil, err
	}
	namespace.Name = name
	return namespace, nil
}

func (s *store) ListNamespaces(_ context.Context, bucket, prefix, after string, limit int) ([]*s3api.NamespaceMetadata, error) {
	namespaces, err := list(s, "namespace/"+bucket+"/", prefix, after, limit, func(namespace *s3api.NamespaceMetadata, name string) { namespace.Name = name })
	if err == nil && len(namespaces) == 0 {
		err = s.checkTableBucket(bucket)
	}
	return namespaces, err
}

func (s *store) DeleteNamespace(ctx context.Context, bucket, name string) error {
	defer s.lockTables(bucket)()
	if _, err := s.GetNamespace(ctx, bucket, name); err != nil {
		return err
	}
	return s.db.Delete(namespaceKey(bucket, name), durable)
}
