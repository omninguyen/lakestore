package s3api

import (
	"cmp"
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
//
// Chunks belong to one object or part each. When a write removes or replaces
// their owner, the store keeps those that the new object does not have as
// garbage, in the same write: otherwise nothing would know of them after a
// crash, and they would never be deleted.
type MetadataStore interface {
	// CreateBucket adds a bucket. It returns ErrBucketAlreadyOwnedByYou if the
	// bucket exists.
	CreateBucket(ctx context.Context, bucket string) error
	// GetBucket returns ErrNoSuchBucket if there is no such bucket.
	GetBucket(ctx context.Context, bucket string) (*BucketMetadata, error)
	// ListBuckets returns the buckets whose names begin with prefix and sort
	// after the name after, in the order of their names, but no more than limit,
	// which is not 0.
	ListBuckets(ctx context.Context, prefix, after string, limit int) ([]*BucketMetadata, error)
	// DeleteBucket removes a bucket and its uploads with all their parts. It
	// returns ErrBucketNotEmpty if there are objects, and ErrNoSuchBucket if
	// there is no such bucket. No write to the bucket may come in between.
	//
	// After any other error, uploads and the bucket may have been removed.
	DeleteBucket(ctx context.Context, bucket string) error
	// CreateTableBucket adds a table bucket of S3 Tables. These are not among the
	// buckets above, which can have the same names. It returns
	// ErrTableBucketExists if there is a table bucket with this name.
	CreateTableBucket(ctx context.Context, bucket *TableBucketMetadata) error
	// GetTableBucket returns ErrNoSuchTableBucket if there is no such table
	// bucket.
	GetTableBucket(ctx context.Context, name string) (*TableBucketMetadata, error)
	// ListTableBuckets is for table buckets what ListBuckets is for buckets.
	ListTableBuckets(ctx context.Context, prefix, after string, limit int) ([]*TableBucketMetadata, error)
	// DeleteTableBucket returns ErrTableBucketNotEmpty if there are namespaces, and
	// ErrNoSuchTableBucket if there is no such table bucket.
	DeleteTableBucket(ctx context.Context, name string) error

	// CreateNamespace adds a namespace to a table bucket. It returns
	// ErrNamespaceExists if there is one with this name, and
	// ErrNoSuchTableBucket if there is no such table bucket.
	CreateNamespace(ctx context.Context, bucket string, namespace *NamespaceMetadata) error
	// GetNamespace returns ErrNoSuchTableBucket or ErrNoSuchNamespace if there is
	// no such namespace.
	GetNamespace(ctx context.Context, bucket, name string) (*NamespaceMetadata, error)
	// ListNamespaces returns the namespaces of a table bucket like ListBuckets. It
	// returns ErrNoSuchTableBucket if there is no such table bucket.
	ListNamespaces(ctx context.Context, bucket, prefix, after string, limit int) ([]*NamespaceMetadata, error)
	// DeleteNamespace returns ErrNamespaceNotEmpty if there are tables, and the
	// errors of GetNamespace.
	DeleteNamespace(ctx context.Context, bucket, name string) error

	// CreateTable adds a table to a table bucket, and the bucket for its files,
	// which ListBuckets does not return. It sets NamespaceID. It returns
	// ErrTableExists if there is a table with this name in the namespace, and the
	// errors of GetNamespace.
	CreateTable(ctx context.Context, bucket string, table *TableMetadata) error
	// GetTable returns ErrNoSuchTable, or the errors of GetNamespace, if there is
	// no such table.
	GetTable(ctx context.Context, bucket, namespace, name string) (*TableMetadata, error)
	// GetTableByID returns ErrNoSuchTableBucket or ErrNoSuchTable if there is no
	// such table.
	GetTableByID(ctx context.Context, bucket, id string) (*TableMetadata, error)
	// ListTables returns the tables that a query selects, in the order of their
	// namespaces and then of their names. It returns ErrNoSuchTableBucket or
	// ErrNoSuchNamespace if there is nowhere to look for them.
	ListTables(ctx context.Context, bucket string, query TablesQuery) ([]*TableMetadata, error)
	// UpdateTable changes a table. update gets the table and changes it, and
	// nothing else changes the table in the meantime. If it returns an error,
	// UpdateTable returns that error and nothing changes. It may change the name
	// and the namespace, but not the ID and the bucket. UpdateTable returns
	// ErrNoSuchNamespace or ErrTableExists if the table cannot have its new name,
	// and the errors of GetTable.
	UpdateTable(ctx context.Context, bucket, namespace, name string, update func(table *TableMetadata) error) error
	// DeleteTable removes a table and the bucket for its files. If check is not
	// nil, it gets the table, and an error from it is returned instead. Other
	// errors are those of GetTable.
	//
	// What is in the bucket can take long to remove, so it stays in the store until
	// DiscardDeletedTables makes garbage of it, also after a crash.
	DeleteTable(ctx context.Context, bucket, namespace, name string, check func(table *TableMetadata) error) error
	DiscardDeletedTables(ctx context.Context) error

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
	// DeleteObject removes an object. It is not an error if there is none. The
	// rest, including check, is as for PutObject.
	DeleteObject(ctx context.Context, bucket, key string, check func(current *ObjectMetadata) error) error
	// ListObjects returns the objects and common prefixes that a query selects,
	// in the order of their keys. It returns ErrNoSuchBucket if there is no such
	// bucket.
	ListObjects(ctx context.Context, bucket string, query ListQuery) ([]*ListedObject, error)

	// CreateUpload adds a multipart upload. The ID differs from that of any
	// other upload. It returns ErrNoSuchBucket if there is no such bucket.
	CreateUpload(ctx context.Context, bucket, key, uploadID string, upload *UploadMetadata) error
	// GetUpload returns ErrNoSuchBucket or ErrNoSuchUpload if there is no such
	// upload, and so do the methods below.
	GetUpload(ctx context.Context, bucket, key, uploadID string) (*UploadMetadata, error)
	// PutPart adds a part to an upload, or replaces the one with the same
	// number. Once an upload has ended, no part can be added to it.
	//
	// After an error other than those of GetUpload, the part may have been
	// written.
	PutPart(ctx context.Context, bucket, key, uploadID string, part *PartMetadata) error
	// CompleteUpload removes an upload and all its parts, and adds the object
	// that complete returns, or replaces the one with the same key. It does all
	// of it or nothing.
	//
	// complete gets the parts in the order of their numbers, and the current
	// object, or nil if there is none. An error from it is returned instead of
	// writing. No other write to the upload or the key may come in between. A
	// store may call complete more than once.
	//
	// After an error other than those of GetUpload and from complete, the
	// object may have been written.
	CompleteUpload(ctx context.Context, bucket, key, uploadID string, complete func(parts []*PartMetadata, current *ObjectMetadata) (*ObjectMetadata, error)) error
	// AbortUpload removes an upload and all its parts.
	AbortUpload(ctx context.Context, bucket, key, uploadID string) error
	// ListParts returns the parts with numbers above after in the order of their
	// numbers, but no more than limit, which is not 0.
	ListParts(ctx context.Context, bucket, key, uploadID string, after, limit int) ([]*PartMetadata, error)
	// ListUploads returns the uploads whose keys a query selects, and common
	// prefixes, in the order of their keys, and then of their IDs. If afterID is
	// not empty, the list begins with the uploads of the key query.After whose
	// IDs sort after it. It returns ErrNoSuchBucket if there is no such bucket.
	ListUploads(ctx context.Context, bucket string, query ListQuery, afterID string) ([]*ListedUpload, error)

	// AddGarbage keeps chunks that never got an owner.
	AddGarbage(ctx context.Context, garbage *Garbage) error
	// ListGarbage returns garbage that is due at a time, from the one after
	// the ID after, or from the start if that is empty. It stops when it has
	// limit chunks. The result is empty when there is no more.
	ListGarbage(ctx context.Context, due time.Time, after string, limit int) ([]*Garbage, error)
	// UpdateGarbage replaces garbage that ListGarbage returned, and removes
	// that which has no chunks any more. What is gone already stays gone.
	UpdateGarbage(ctx context.Context, garbage []*Garbage) error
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
	Chunks       []Chunk           `json:"chunks,omitempty"`   // in the order of the data
	UploadID     string            `json:"uploadId,omitempty"` // if it was uploaded in parts
	Parts        []ObjectPart      `json:"parts,omitempty"`    // these parts, in the order of the data
}

// ListQuery selects keys in a bucket. Keys sort by their bytes.
type ListQuery struct {
	Prefix string // only keys that begin with it
	// If a key has the delimiter after the prefix, the list has only its common
	// prefix, which ends with the first delimiter, once for all such keys.
	// There are no common prefixes if this is empty.
	Delimiter string
	After     string // only keys and common prefixes that sort after it
	Limit     int    // of keys and common prefixes together, not 0
}

// CommonPrefix returns the common prefix that stands for a key with the prefix
// of the query, if there is one.
func (q *ListQuery) CommonPrefix(key string) (prefix string, ok bool) {
	if q.Delimiter == "" {
		return "", false
	}
	i := strings.Index(key[len(q.Prefix):], q.Delimiter)
	if i < 0 {
		return "", false
	}
	return key[:len(q.Prefix)+i+len(q.Delimiter)], true
}

// ListedObject is what a list says about an object. The names in JSON are those
// in ObjectMetadata, so that a store can read its records of objects as this.
type ListedObject struct {
	Key          string    `json:"-"`
	CommonPrefix bool      `json:"-"` // Key is a common prefix, and the rest is empty
	Size         int64     `json:"size"`
	ETag         string    `json:"etag"` // without quotes
	LastModified time.Time `json:"lastModified"`
	Checksum     *Checksum `json:"checksum,omitempty"`
}

// ObjectPart is a part that an object was uploaded in.
type ObjectPart struct {
	Number   int    `json:"number"`
	Size     int64  `json:"size"`
	Checksum string `json:"checksum"` // the algorithm is that of the object
}

// maxObjectChunks keeps the metadata of an object below 5 MB, because databases
// limit the size of a record. For chunks of 8 MB, that is an object of 512 GB.
const maxObjectChunks = 1 << 16

// UploadMetadata is what the gateway knows about a multipart upload, stored as
// JSON too.
type UploadMetadata struct {
	Initiated    time.Time         `json:"initiated"`
	Headers      map[string]string `json:"headers,omitempty"` // for the object
	UserMetadata map[string]string `json:"userMetadata,omitempty"`
	// Empty if the client did not choose a checksum.
	ChecksumAlgorithm string `json:"checksumAlgorithm,omitempty"`
	ChecksumType      string `json:"checksumType,omitempty"`
}

// ListedUpload is what a list says about a multipart upload. As in ListedObject,
// the names in JSON are those in UploadMetadata.
type ListedUpload struct {
	Key               string    `json:"-"`
	CommonPrefix      bool      `json:"-"` // Key is a common prefix, and the rest is empty
	UploadID          string    `json:"-"`
	Initiated         time.Time `json:"initiated"`
	ChecksumAlgorithm string    `json:"checksumAlgorithm,omitempty"`
	ChecksumType      string    `json:"checksumType,omitempty"`
}

// PartMetadata is what the gateway knows about a part of a multipart upload,
// stored as JSON too.
type PartMetadata struct {
	Number       int       `json:"number"`
	Size         int64     `json:"size"`
	ETag         string    `json:"etag"` // without quotes
	LastModified time.Time `json:"lastModified"`
	Checksum     *Checksum `json:"checksum,omitempty"`
	Chunks       []Chunk   `json:"chunks,omitempty"`
}

// Chunk is a part of an object's data, stored as one file on a volume server.
type Chunk struct {
	FileID string `json:"fid"`
	Size   int64  `json:"size"`
}

// Garbage is chunks that nothing refers to, stored as JSON too.
type Garbage struct {
	ID       string    `json:"-"`                  // set by ListGarbage
	Due      time.Time `json:"due"`                // when to delete the chunks
	Attempts int       `json:"attempts,omitempty"` // how often that has failed
	Chunks   []Chunk   `json:"chunks,omitempty"`
}

// NewGarbage returns garbage that has just lost its owner, or never had one.
func NewGarbage(chunks []Chunk) *Garbage {
	return &Garbage{Due: time.Now().Add(garbageDelay).UTC(), Chunks: chunks}
}

// UnusedChunks returns the chunks of an object that the one replacing it does not
// have. They are garbage. Either object can be nil for none.
func UnusedChunks(current, object *ObjectMetadata) []Chunk {
	if current == nil {
		return nil
	}
	if object == nil {
		return current.Chunks
	}
	inObject := make(map[string]bool, len(object.Chunks))
	for _, chunk := range object.Chunks {
		inObject[chunk.FileID] = true
	}
	return slices.DeleteFunc(slices.Clone(current.Chunks), func(chunk Chunk) bool { return inObject[chunk.FileID] })
}

// SplitParts splits the parts of an upload into those whose data its object has,
// and those whose data is garbage. Parts without data count as used.
func SplitParts(parts []*PartMetadata, object *ObjectMetadata) (used, unused []*PartMetadata) {
	inObject := make(map[string]bool, len(object.Chunks))
	for _, chunk := range object.Chunks {
		inObject[chunk.FileID] = true
	}
	for _, part := range parts {
		if len(part.Chunks) == 0 || inObject[part.Chunks[0].FileID] {
			used = append(used, part)
		} else {
			unused = append(unused, part)
		}
	}
	return used, unused
}

// BucketMetadata is what the gateway knows about a bucket, stored as JSON too.
type BucketMetadata struct {
	Name    string    `json:"-"` // set by the store
	Created time.Time `json:"created"`
}

// TableBucketMetadata is what the gateway knows about a table bucket, stored as
// JSON too.
type TableBucketMetadata struct {
	Name    string    `json:"-"` // set by the store
	ID      string    `json:"id"`
	Created time.Time `json:"created"`
}

// NamespaceMetadata is what the gateway knows about a namespace in a table bucket,
// stored as JSON too.
type NamespaceMetadata struct {
	Name    string    `json:"-"` // set by the store
	ID      string    `json:"id"`
	Created time.Time `json:"created"`
	Owner   string    `json:"owner,omitempty"` // whatever a client of Iceberg says
}

// TableMetadata is what the gateway knows about a table, stored as JSON too.
type TableMetadata struct {
	Namespace    string    `json:"-"` // set by the store, like the name
	Name         string    `json:"-"`
	ID           string    `json:"id"`
	NamespaceID  string    `json:"namespaceId"` // set by the store
	Created      time.Time `json:"created"`
	Modified     time.Time `json:"modified"`
	VersionToken string    `json:"versionToken"` // differs after each change
	Bucket       string    `json:"bucket"`       // for its files
	// MetadataLocation is the file that says what is in the table, empty until
	// the first one is written.
	MetadataLocation string `json:"metadataLocation,omitempty"`
	// MetadataFile is only for writing: if it is not nil, the store also adds it to
	// the bucket, as the file at MetadataLocation. There is nothing there yet.
	MetadataFile *ObjectMetadata `json:"-"`
}

// TablesQuery selects tables in a table bucket.
type TablesQuery struct {
	Namespace string // only tables in it, unless it is empty
	Prefix    string // only names that begin with it
	// Only tables after the one with this name in this namespace, which need not
	// exist.
	AfterNamespace, AfterName string
	Limit                     int // not 0
}

// tableStorageSuffix is what the names of the buckets for the files of tables
// end with. No other bucket can have such a name.
const tableStorageSuffix = "--table-s3"

// IsTableStorage reports whether a bucket has this name because it is for the
// files of a table.
func IsTableStorage(bucket string) bool {
	return strings.HasSuffix(bucket, tableStorageSuffix)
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
	if !validBucketName(bucket) || IsTableStorage(bucket) {
		return errInvalidBucketName
	}
	return s.MetadataStore.CreateBucket(ctx, bucket)
}

func (s checkedStore) CreateTableBucket(ctx context.Context, bucket *TableBucketMetadata) error {
	if err := checkTableBucketName(bucket.Name); err != nil {
		return err
	}
	return s.MetadataStore.CreateTableBucket(ctx, bucket)
}

func (s checkedStore) CreateNamespace(ctx context.Context, bucket string, namespace *NamespaceMetadata) error {
	if err := checkNamespace(namespace.Name); err != nil {
		return err
	}
	return s.MetadataStore.CreateNamespace(ctx, bucket, namespace)
}

func (s checkedStore) CreateTable(ctx context.Context, bucket string, table *TableMetadata) error {
	if !tableNameFormat.MatchString(table.Name) {
		return errInvalidTable
	}
	if !validBucketName(table.Bucket) || !IsTableStorage(table.Bucket) {
		return errInvalidBucketName
	}
	if err := table.checkMetadataFile(); err != nil {
		return err
	}
	return s.MetadataStore.CreateTable(ctx, bucket, table)
}

func (s checkedStore) UpdateTable(ctx context.Context, bucket, namespace, name string, update func(table *TableMetadata) error) error {
	return s.MetadataStore.UpdateTable(ctx, bucket, namespace, name, func(table *TableMetadata) error {
		if err := update(table); err != nil {
			return err
		}
		if err := table.checkMetadataFile(); err != nil {
			return err
		}
		return checkTableNames(table.Namespace, table.Name)
	})
}

func (t *TableMetadata) checkMetadataFile() error {
	if t.MetadataFile == nil {
		return nil
	}
	if !t.isMetadataLocation(t.MetadataLocation) {
		return fmt.Errorf("%s is not in the bucket of the table", t.MetadataLocation)
	}
	return cmp.Or(checkKey(t.MetadataKey()), checkChunks(t.MetadataFile.Chunks, t.MetadataFile.Size))
}

func (s checkedStore) PutObject(ctx context.Context, bucket, key string, object *ObjectMetadata, check func(current *ObjectMetadata) error) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if err := checkChunks(object.Chunks, object.Size); err != nil {
		return err
	}
	return s.MetadataStore.PutObject(ctx, bucket, key, object, check)
}

func (s checkedStore) CreateUpload(ctx context.Context, bucket, key, uploadID string, upload *UploadMetadata) error {
	if err := checkKey(key); err != nil {
		return err
	}
	return s.MetadataStore.CreateUpload(ctx, bucket, key, uploadID, upload)
}

func (s checkedStore) PutPart(ctx context.Context, bucket, key, uploadID string, part *PartMetadata) error {
	if err := checkChunks(part.Chunks, part.Size); err != nil {
		return err
	}
	return s.MetadataStore.PutPart(ctx, bucket, key, uploadID, part)
}

func (s checkedStore) CompleteUpload(ctx context.Context, bucket, key, uploadID string, complete func([]*PartMetadata, *ObjectMetadata) (*ObjectMetadata, error)) error {
	return s.MetadataStore.CompleteUpload(ctx, bucket, key, uploadID, func(parts []*PartMetadata, current *ObjectMetadata) (*ObjectMetadata, error) {
		object, err := complete(parts, current)
		if err == nil {
			err = checkChunks(object.Chunks, object.Size)
		}
		return object, err
	})
}

func checkChunks(chunks []Chunk, want int64) error {
	size := int64(0)
	for _, chunk := range chunks {
		size += chunk.Size
	}
	if size != want {
		return fmt.Errorf("the chunks hold %d bytes instead of %d", size, want)
	}
	return nil
}
