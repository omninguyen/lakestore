package leveldb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"hash/maphash"
	"slices"
	"strings"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/util"

	"github.com/omninguyen/lakestore/lake/s3api"
)

func tableBucketKey(name string) []byte {
	return []byte("tablebucket/" + name)
}

// namespaceKey is unambiguous because no name can have a slash.
func namespaceKey(bucket, name string) []byte {
	return []byte("namespace/" + bucket + "/" + name)
}

func tableKey(bucket, namespace, name string) []byte {
	return []byte("table/" + bucket + "/" + namespace + "/" + name)
}

// tableIDKey is for a tableName.
func tableIDKey(bucket, id string) []byte {
	return []byte("tableid/" + bucket + "/" + id)
}

type tableName struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// deletedTableKey is for the bucket with the files of a table that is deleted. Its
// record is empty.
func deletedTableKey(storage string) []byte {
	return []byte("deletedtable/" + storage)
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
	switch tables, err := s.ListTables(ctx, bucket, s3api.TablesQuery{Namespace: name, Limit: 1}); {
	case err != nil:
		return err
	case len(tables) > 0:
		return s3api.ErrNamespaceNotEmpty
	}
	return s.db.Delete(namespaceKey(bucket, name), durable)
}

func (s *store) CreateTable(ctx context.Context, bucket string, table *s3api.TableMetadata) error {
	defer s.lockTables(bucket)()
	if err := s.checkNewTable(ctx, bucket, table); err != nil {
		return err
	}
	batch := new(leveldb.Batch)
	if err := put(batch, tableKey(bucket, table.Namespace, table.Name), table); err != nil {
		return err
	}
	if err := put(batch, tableIDKey(bucket, table.ID), tableName{table.Namespace, table.Name}); err != nil {
		return err
	}
	if err := put(batch, bucketKey(table.Bucket), s3api.BucketMetadata{Created: table.Created}); err != nil {
		return err
	}
	if err := putMetadataFile(batch, table); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

func (s *store) GetTable(ctx context.Context, bucket, namespace, name string) (*s3api.TableMetadata, error) {
	table, err := get[s3api.TableMetadata](s, tableKey(bucket, namespace, name))
	if err != nil {
		return nil, err
	}
	if table == nil {
		if _, err := s.GetNamespace(ctx, bucket, namespace); err != nil {
			return nil, err
		}
		return nil, s3api.ErrNoSuchTable
	}
	table.Namespace, table.Name = namespace, name
	return table, nil
}

func (s *store) GetTableByID(ctx context.Context, bucket, id string) (*s3api.TableMetadata, error) {
	defer s.lockTables(bucket)() // the table must keep its name for as long as this takes
	name, err := get[tableName](s, tableIDKey(bucket, id))
	if err != nil {
		return nil, err
	}
	if name == nil {
		return nil, cmp.Or(s.checkTableBucket(bucket), error(s3api.ErrNoSuchTable))
	}
	return s.GetTable(ctx, bucket, name.Namespace, name.Name)
}

func (s *store) ListTables(ctx context.Context, bucket string, query s3api.TablesQuery) ([]*s3api.TableMetadata, error) {
	kind := "table/" + bucket + "/"
	tables := util.BytesPrefix([]byte(kind))
	if query.Namespace != "" {
		tables = util.BytesPrefix(tableKey(bucket, query.Namespace, ""))
	}
	iter := s.db.NewIterator(tables, nil)
	defer iter.Release()
	var list []*s3api.TableMetadata
	start := tables.Start
	if query.AfterNamespace != "" {
		after := append(tableKey(bucket, query.AfterNamespace, query.AfterName), 0)
		start = slices.MaxFunc([][]byte{start, after}, bytes.Compare)
	}
	more := iter.Seek(start)
	for more && len(list) < query.Limit {
		// A slash sorts before all characters of names, so this is the order of
		// the namespaces.
		namespace, name, _ := strings.Cut(string(iter.Key()[len(kind):]), "/")
		if !strings.HasPrefix(name, query.Prefix) {
			if name < query.Prefix {
				more = iter.Seek(tableKey(bucket, namespace, query.Prefix))
			} else {
				more = iter.Seek(util.BytesPrefix(tableKey(bucket, namespace, "")).Limit)
			}
			continue
		}
		table, err := decode[s3api.TableMetadata](iter.Key(), iter.Value())
		if err != nil {
			return nil, err
		}
		table.Namespace, table.Name = namespace, name
		list = append(list, table)
		more = iter.Next()
	}
	if err := iter.Error(); err != nil || len(list) > 0 {
		return list, err
	}
	if query.Namespace != "" {
		_, err := s.GetNamespace(ctx, bucket, query.Namespace)
		return nil, err
	}
	return nil, s.checkTableBucket(bucket)
}

func (s *store) UpdateTable(ctx context.Context, bucket, namespace, name string, update func(table *s3api.TableMetadata) error) error {
	defer s.lockTables(bucket)()
	table, err := s.GetTable(ctx, bucket, namespace, name)
	if err != nil {
		return err
	}
	if err := update(table); err != nil {
		return err
	}
	batch := new(leveldb.Batch)
	if renamed := (tableName{table.Namespace, table.Name}); renamed != (tableName{namespace, name}) {
		if err := s.checkNewTable(ctx, bucket, table); err != nil {
			return err
		}
		batch.Delete(tableKey(bucket, namespace, name))
		if err := put(batch, tableIDKey(bucket, table.ID), renamed); err != nil {
			return err
		}
	}
	if err := put(batch, tableKey(bucket, table.Namespace, table.Name), table); err != nil {
		return err
	}
	if err := putMetadataFile(batch, table); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

// putMetadataFile adds the new metadata file of a table, if there is one. As long
// as the table is locked, its bucket stays.
func putMetadataFile(batch *leveldb.Batch, table *s3api.TableMetadata) error {
	if table.MetadataFile == nil {
		return nil
	}
	return put(batch, objectKey(table.Bucket, table.MetadataKey()), table.MetadataFile)
}

// checkNewTable returns an error if there cannot be a new table with the name of
// this one. Else it sets NamespaceID.
func (s *store) checkNewTable(ctx context.Context, bucket string, table *s3api.TableMetadata) error {
	switch _, err := s.GetTable(ctx, bucket, table.Namespace, table.Name); err {
	case nil:
		return s3api.ErrTableExists
	case s3api.ErrNoSuchTable:
	default:
		return err
	}
	namespace, err := s.GetNamespace(ctx, bucket, table.Namespace)
	if err != nil {
		return err
	}
	table.NamespaceID = namespace.ID
	return nil
}

func (s *store) DeleteTable(ctx context.Context, bucket, namespace, name string, check func(table *s3api.TableMetadata) error) error {
	defer s.lockTables(bucket)()
	table, err := s.GetTable(ctx, bucket, namespace, name)
	if err != nil {
		return err
	}
	if check != nil {
		if err := check(table); err != nil {
			return err
		}
	}
	batch := new(leveldb.Batch)
	batch.Delete(tableKey(bucket, namespace, name))
	batch.Delete(tableIDKey(bucket, table.ID))
	batch.Delete(bucketKey(table.Bucket))
	batch.Put(deletedTableKey(table.Bucket), nil)
	// After this, nothing can be added to the files of the table.
	lock := s.bucketLock(table.Bucket)
	lock.Lock()
	defer lock.Unlock()
	return s.db.Write(batch, durable)
}

func (s *store) DiscardDeletedTables(ctx context.Context) error {
	iter := s.db.NewIterator(util.BytesPrefix(deletedTableKey("")), nil)
	defer iter.Release()
	for iter.Next() {
		storage := string(iter.Key()[len(deletedTableKey("")):])
		if err := s.discard(ctx, storage, deletedTableKey(storage)); err != nil {
			return err
		}
	}
	return iter.Error()
}
