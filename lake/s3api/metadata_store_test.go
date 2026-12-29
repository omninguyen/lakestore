package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// memoryStore is a store for the tests of this package. They cannot use those
// for real databases, whose packages import this one.
type memoryStore struct {
	mu      sync.Mutex
	buckets map[string]map[string]*ObjectMetadata
	created map[string]time.Time        // the buckets
	uploads map[[3]string]*memoryUpload // by bucket, key and ID
	garbage map[string]*Garbage         // by ID
	added   int                         // to garbage, ever

	tableBuckets map[string]*TableBucketMetadata
	namespaces   map[string]map[string]*NamespaceMetadata // by table bucket and name
	tables       map[[3]string]*TableMetadata             // by table bucket, namespace and name
	discarded    []*Garbage                               // of deleted tables
}

type memoryUpload struct {
	metadata *UploadMetadata
	parts    map[int]*PartMetadata
}

func newMemoryStore() *memoryStore {
	return &memoryStore{buckets: map[string]map[string]*ObjectMetadata{}, created: map[string]time.Time{}, uploads: map[[3]string]*memoryUpload{}, garbage: map[string]*Garbage{}, tableBuckets: map[string]*TableBucketMetadata{}, namespaces: map[string]map[string]*NamespaceMetadata{}, tables: map[[3]string]*TableMetadata{}}
}

func (s *memoryStore) CreateBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] != nil {
		return ErrBucketAlreadyOwnedByYou
	}
	s.buckets[bucket] = make(map[string]*ObjectMetadata)
	s.created[bucket] = time.Now()
	return nil
}

func (s *memoryStore) GetBucket(_ context.Context, bucket string) (*BucketMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return nil, ErrNoSuchBucket
	}
	return &BucketMetadata{bucket, s.created[bucket]}, nil
}

func (s *memoryStore) ListBuckets(_ context.Context, prefix, after string, limit int) ([]*BucketMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*BucketMetadata
	for _, name := range slices.Sorted(maps.Keys(s.buckets)) {
		if strings.HasPrefix(name, prefix) && name > after && len(list) < limit && !IsTableStorage(name) {
			list = append(list, &BucketMetadata{name, s.created[name]})
		}
	}
	return list, nil
}

func (s *memoryStore) DeleteBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return ErrNoSuchBucket
	}
	if len(s.buckets[bucket]) > 0 {
		return ErrBucketNotEmpty
	}
	for id, upload := range s.uploads {
		if id[0] == bucket {
			s.endUpload(bucket, id[1], id[2], upload.list())
		}
	}
	delete(s.buckets, bucket)
	delete(s.created, bucket)
	return nil
}

func (s *memoryStore) CreateTableBucket(_ context.Context, bucket *TableBucketMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[bucket.Name] != nil {
		return ErrTableBucketExists
	}
	s.tableBuckets[bucket.Name] = bucket
	s.namespaces[bucket.Name] = make(map[string]*NamespaceMetadata)
	return nil
}

func (s *memoryStore) GetTableBucket(_ context.Context, name string) (*TableBucketMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[name] == nil {
		return nil, ErrNoSuchTableBucket
	}
	return s.tableBuckets[name], nil
}

func (s *memoryStore) ListTableBuckets(_ context.Context, prefix, after string, limit int) ([]*TableBucketMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return listMap(s.tableBuckets, prefix, after, limit), nil
}

func (s *memoryStore) DeleteTableBucket(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[name] == nil {
		return ErrNoSuchTableBucket
	}
	if len(s.namespaces[name]) > 0 {
		return ErrTableBucketNotEmpty
	}
	delete(s.tableBuckets, name)
	delete(s.namespaces, name)
	return nil
}

func (s *memoryStore) CreateNamespace(_ context.Context, bucket string, namespace *NamespaceMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[bucket] == nil {
		return ErrNoSuchTableBucket
	}
	if s.namespaces[bucket][namespace.Name] != nil {
		return ErrNamespaceExists
	}
	s.namespaces[bucket][namespace.Name] = namespace
	return nil
}

func (s *memoryStore) GetNamespace(_ context.Context, bucket, name string) (*NamespaceMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.namespace(bucket, name)
}

func (s *memoryStore) namespace(bucket, name string) (*NamespaceMetadata, error) {
	if s.tableBuckets[bucket] == nil {
		return nil, ErrNoSuchTableBucket
	}
	if s.namespaces[bucket][name] == nil {
		return nil, ErrNoSuchNamespace
	}
	return s.namespaces[bucket][name], nil
}

func (s *memoryStore) ListNamespaces(_ context.Context, bucket, prefix, after string, limit int) ([]*NamespaceMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[bucket] == nil {
		return nil, ErrNoSuchTableBucket
	}
	return listMap(s.namespaces[bucket], prefix, after, limit), nil
}

func (s *memoryStore) DeleteNamespace(_ context.Context, bucket, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.namespace(bucket, name); err != nil {
		return err
	}
	for id := range s.tables {
		if id[0] == bucket && id[1] == name {
			return ErrNamespaceNotEmpty
		}
	}
	delete(s.namespaces[bucket], name)
	return nil
}

func (s *memoryStore) CreateTable(_ context.Context, bucket string, table *TableMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	namespace, err := s.namespace(bucket, table.Namespace)
	if err != nil {
		return err
	}
	id := [3]string{bucket, table.Namespace, table.Name}
	if s.tables[id] != nil {
		return ErrTableExists
	}
	table.NamespaceID = namespace.ID
	s.buckets[table.Bucket] = make(map[string]*ObjectMetadata)
	s.created[table.Bucket] = table.Created
	s.putTable(id, *table)
	return nil
}

func (s *memoryStore) putTable(id [3]string, table TableMetadata) {
	if table.MetadataFile != nil {
		s.buckets[table.Bucket][table.MetadataKey()] = table.MetadataFile
		table.MetadataFile = nil
	}
	s.tables[id] = &table
}

func (s *memoryStore) GetTable(_ context.Context, bucket, namespace, name string) (*TableMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.table(bucket, namespace, name)
}

func (s *memoryStore) table(bucket, namespace, name string) (*TableMetadata, error) {
	if _, err := s.namespace(bucket, namespace); err != nil {
		return nil, err
	}
	if table := s.tables[[3]string{bucket, namespace, name}]; table != nil {
		return table, nil
	}
	return nil, ErrNoSuchTable
}

func (s *memoryStore) GetTableByID(_ context.Context, bucket, id string) (*TableMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[bucket] == nil {
		return nil, ErrNoSuchTableBucket
	}
	for name, table := range s.tables {
		if name[0] == bucket && table.ID == id {
			return table, nil
		}
	}
	return nil, ErrNoSuchTable
}

func (s *memoryStore) ListTables(_ context.Context, bucket string, query TablesQuery) ([]*TableMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tableBuckets[bucket] == nil {
		return nil, ErrNoSuchTableBucket
	}
	if query.Namespace != "" && s.namespaces[bucket][query.Namespace] == nil {
		return nil, ErrNoSuchNamespace
	}
	compare := func(a, b [3]string) int { return slices.Compare(a[:], b[:]) }
	var list []*TableMetadata
	for _, id := range slices.SortedFunc(maps.Keys(s.tables), compare) {
		if id[0] == bucket && (query.Namespace == "" || id[1] == query.Namespace) && strings.HasPrefix(id[2], query.Prefix) &&
			compare(id, [3]string{bucket, query.AfterNamespace, query.AfterName}) > 0 && len(list) < query.Limit {
			list = append(list, s.tables[id])
		}
	}
	return list, nil
}

func (s *memoryStore) UpdateTable(_ context.Context, bucket, namespace, name string, update func(*TableMetadata) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	table, err := s.table(bucket, namespace, name)
	if err != nil {
		return err
	}
	changed := *table
	if err := update(&changed); err != nil {
		return err
	}
	from, to := [3]string{bucket, namespace, name}, [3]string{bucket, changed.Namespace, changed.Name}
	if from != to {
		target, err := s.namespace(bucket, changed.Namespace)
		if err != nil {
			return err
		}
		if s.tables[to] != nil {
			return ErrTableExists
		}
		changed.NamespaceID = target.ID
		delete(s.tables, from)
	}
	s.putTable(to, changed)
	return nil
}

func (s *memoryStore) DeleteTable(_ context.Context, bucket, namespace, name string, check func(*TableMetadata) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	table, err := s.table(bucket, namespace, name)
	if err != nil {
		return err
	}
	if check != nil {
		if err := check(table); err != nil {
			return err
		}
	}
	delete(s.tables, [3]string{bucket, namespace, name})
	for _, object := range s.buckets[table.Bucket] {
		s.discarded = append(s.discarded, NewGarbage(object.Chunks))
	}
	delete(s.buckets, table.Bucket)
	delete(s.created, table.Bucket)
	return nil
}

func (s *memoryStore) DiscardDeletedTables(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, garbage := range s.discarded {
		s.addGarbage(garbage)
	}
	s.discarded = nil
	return nil
}

func listMap[T any](records map[string]T, prefix, after string, limit int) (list []T) {
	for _, name := range slices.Sorted(maps.Keys(records)) {
		if strings.HasPrefix(name, prefix) && name > after && len(list) < limit {
			list = append(list, records[name])
		}
	}
	return list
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
	s.replaceObject(bucket, key, object)
	return nil
}

func (s *memoryStore) replaceObject(bucket, key string, object *ObjectMetadata) {
	s.addGarbage(NewGarbage(UnusedChunks(s.buckets[bucket][key], object)))
	s.buckets[bucket][key] = object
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

func (s *memoryStore) DeleteObject(_ context.Context, bucket, key string, check func(*ObjectMetadata) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return ErrNoSuchBucket
	}
	current := s.buckets[bucket][key]
	if check != nil {
		if err := check(current); err != nil {
			return err
		}
	}
	if current != nil {
		s.addGarbage(NewGarbage(current.Chunks))
		delete(s.buckets[bucket], key)
	}
	return nil
}

func (s *memoryStore) ListObjects(_ context.Context, bucket string, query ListQuery) ([]*ListedObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return nil, ErrNoSuchBucket
	}
	var list []*ListedObject
	last := query.After
	for _, key := range slices.Sorted(maps.Keys(s.buckets[bucket])) {
		if len(list) == query.Limit || !strings.HasPrefix(key, query.Prefix) {
			continue
		}
		object := s.buckets[bucket][key]
		listed := &ListedObject{key, false, object.Size, object.ETag, object.LastModified, object.Checksum}
		if prefix, ok := query.CommonPrefix(key); ok {
			listed = &ListedObject{Key: prefix, CommonPrefix: true}
		}
		if listed.Key > last {
			list = append(list, listed)
			last = listed.Key
		}
	}
	return list, nil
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

func (s *memoryStore) PutPart(_ context.Context, bucket, key, uploadID string, part *PartMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return err
	}
	if replaced := upload.parts[part.Number]; replaced != nil {
		s.addGarbage(NewGarbage(replaced.Chunks))
	}
	upload.parts[part.Number] = part
	return nil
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
	_, unused := SplitParts(upload.list(), object)
	s.endUpload(bucket, key, uploadID, unused)
	s.replaceObject(bucket, key, object)
	return nil
}

func (s *memoryStore) endUpload(bucket, key, uploadID string, unused []*PartMetadata) {
	delete(s.uploads, [3]string{bucket, key, uploadID})
	for _, part := range unused {
		s.addGarbage(NewGarbage(part.Chunks))
	}
}

func (s *memoryStore) AbortUpload(_ context.Context, bucket, key, uploadID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	upload, err := s.upload(bucket, key, uploadID)
	if err != nil {
		return err
	}
	s.endUpload(bucket, key, uploadID, upload.list())
	return nil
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

func (s *memoryStore) ListUploads(_ context.Context, bucket string, query ListQuery, afterID string) ([]*ListedUpload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return nil, ErrNoSuchBucket
	}
	var list []*ListedUpload
	seen := make(map[string]bool)
	for _, id := range slices.SortedFunc(maps.Keys(s.uploads), func(a, b [3]string) int { return slices.Compare(a[:], b[:]) }) {
		key, uploadID, upload := id[1], id[2], s.uploads[id].metadata
		if id[0] != bucket || !strings.HasPrefix(key, query.Prefix) || len(list) == query.Limit {
			continue
		}
		if prefix, ok := query.CommonPrefix(key); ok {
			if prefix > query.After && !seen[prefix] {
				seen[prefix] = true
				list = append(list, &ListedUpload{Key: prefix, CommonPrefix: true})
			}
		} else if key > query.After || key == query.After && afterID != "" && uploadID > afterID {
			list = append(list, &ListedUpload{key, false, uploadID, upload.Initiated, upload.ChecksumAlgorithm, upload.ChecksumType})
		}
	}
	return list, nil
}

func (u *memoryUpload) list() []*PartMetadata {
	return slices.SortedFunc(maps.Values(u.parts), func(a, b *PartMetadata) int { return a.Number - b.Number })
}

func (s *memoryStore) AddGarbage(ctx context.Context, garbage *Garbage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addGarbage(garbage)
	return nil
}

func (s *memoryStore) addGarbage(garbage *Garbage) {
	if len(garbage.Chunks) > 0 {
		s.added++
		id := fmt.Sprintf("%013d/%09d", garbage.Due.UnixMilli(), s.added)
		s.garbage[id] = &Garbage{ID: id, Due: garbage.Due, Attempts: garbage.Attempts, Chunks: garbage.Chunks}
	}
}

func (s *memoryStore) ListGarbage(_ context.Context, due time.Time, after string, limit int) ([]*Garbage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*Garbage
	for _, id := range slices.Sorted(maps.Keys(s.garbage)) {
		if garbage := s.garbage[id]; id > after && !garbage.Due.After(due) && limit > 0 {
			list = append(list, garbage)
			limit -= len(garbage.Chunks)
		}
	}
	return list, nil
}

func (s *memoryStore) UpdateGarbage(_ context.Context, garbage []*Garbage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, garbage := range garbage {
		if s.garbage[garbage.ID] != nil {
			delete(s.garbage, garbage.ID)
			s.addGarbage(garbage)
		}
	}
	return nil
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
	if err := s.CreateBucket(ctx, "a--table-s3"); !errors.Is(err, errInvalidBucketName) {
		t.Errorf("CreateBucket with a name that is for tables: %v", err)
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
	if err := s.PutPart(ctx, "bkt", "k", id, &PartMetadata{Number: 1, Size: 3, Chunks: object.Chunks[:1]}); err == nil {
		t.Error("PutPart accepted a part with missing data")
	}
	if err := s.PutPart(ctx, "bkt", "k", id, &PartMetadata{Number: 1, Size: 3, Chunks: object.Chunks}); err != nil {
		t.Errorf("PutPart: %v", err)
	}
	if err := errors.Join(s.CreateTableBucket(ctx, &TableBucketMetadata{Name: "lake"}), s.CreateNamespace(ctx, "lake", &NamespaceMetadata{Name: "sales"})); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ name, bucket string }{{"orders", "orders"}, {"orders", "A--table-s3"}, {"orders/a", "a--table-s3"}} {
		if err := s.CreateTable(ctx, "lake", &TableMetadata{Namespace: "sales", Name: tt.name, Bucket: tt.bucket}); err == nil {
			t.Errorf("CreateTable accepted %+v", tt)
		}
	}
	if err := s.CreateTable(ctx, "lake", &TableMetadata{Namespace: "sales", Name: "orders", Bucket: "a--table-s3"}); err != nil {
		t.Fatal(err)
	}
	for name, ok := range map[string]bool{"orders2": true, "orders/a": false} {
		if err := s.UpdateTable(ctx, "lake", "sales", "orders", func(table *TableMetadata) error { table.Name = name; return nil }); (err == nil) != ok {
			t.Errorf("UpdateTable to %s: %v", name, err)
		}
		if ok {
			if err := s.UpdateTable(ctx, "lake", "sales", name, func(table *TableMetadata) error { table.Name = "orders"; return nil }); err != nil {
				t.Error(err)
			}
		}
	}
	for _, tt := range []struct {
		location string
		size     int64
		ok       bool
	}{
		{"s3://a--table-s3/a.metadata.json", 3, true},
		{"s3://a--table-s3/a.metadata.json", 2, false},
		{"s3://a--table-s3/../a.metadata.json", 3, false},
		{"s3://b--table-s3/a.metadata.json", 3, false},
	} {
		file := &ObjectMetadata{Size: tt.size, Chunks: object.Chunks}
		err := s.UpdateTable(ctx, "lake", "sales", "orders", func(table *TableMetadata) error {
			table.MetadataLocation, table.MetadataFile = tt.location, file
			return nil
		})
		if (err == nil) != tt.ok {
			t.Errorf("UpdateTable with a file at %s: %v", tt.location, err)
		}
		_ = s.DeleteTable(ctx, "lake", "sales", "new", nil)
		err = s.CreateTable(ctx, "lake", &TableMetadata{Namespace: "sales", Name: "new", Bucket: "a--table-s3", MetadataLocation: tt.location, MetadataFile: file})
		if (err == nil) != tt.ok {
			t.Errorf("CreateTable with a file at %s: %v", tt.location, err)
		}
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
