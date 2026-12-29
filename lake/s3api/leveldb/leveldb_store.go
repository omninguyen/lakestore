// Package leveldb keeps metadata in LevelDB, a database embedded in the
// gateway. Only one process can open it, so it fits a single gateway.
package leveldb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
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
	// Writes depend on what they read, so those of the same key exclude each
	// other. Keys share locks, but one for all would mean that LevelDB cannot
	// write to the disk once for several of them.
	keys [1024]sync.Mutex
	// Creating and deleting a bucket excludes all writes to it, too. These are
	// always locked before those of keys.
	buckets [1024]sync.RWMutex
	// Writes to table buckets lock one of these before any of the above.
	tableBuckets [64]sync.Mutex
	seed         maphash.Seed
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
	return &store{storage: files, db: db, seed: maphash.MakeSeed()}, nil
}

func (s *store) Close() error {
	return errors.Join(s.db.Close(), s.storage.Close())
}

// lock excludes other writes to an object and its uploads, and the creation and
// deletion of its bucket, until unlock is called.
func (s *store) lock(bucket, key string) (unlock func()) {
	bucketLock := s.bucketLock(bucket)
	keyLock := &s.keys[maphash.String(s.seed, objectName(bucket, key))%uint64(len(s.keys))]
	bucketLock.RLock()
	keyLock.Lock()
	return func() {
		keyLock.Unlock()
		bucketLock.RUnlock()
	}
}

func (s *store) bucketLock(bucket string) *sync.RWMutex {
	return &s.buckets[maphash.String(s.seed, bucket)%uint64(len(s.buckets))]
}

func bucketKey(bucket string) []byte {
	if s3api.IsTableStorage(bucket) { // not one that ListBuckets returns
		return []byte("tablestorage/" + bucket)
	}
	return []byte("bucket/" + bucket)
}

// objectName is unambiguous because bucket names cannot contain a slash.
func objectName(bucket, key string) string {
	return bucket + "/" + key
}

func objectKey(bucket, key string) []byte {
	return []byte("object/" + objectName(bucket, key))
}

// uploadKey sorts by key and then by upload ID, which has only hex digits.
func uploadKey(bucket, key, uploadID string) []byte {
	return append(uploadPrefix(bucket, key), "\x00"+uploadID...)
}

// uploadPrefix is what the records of all uploads begin with whose keys begin
// with prefix.
func uploadPrefix(bucket, prefix string) []byte {
	return []byte("upload/" + bucket + "/" + strings.ReplaceAll(prefix, "\x00", "\x00\xff"))
}

// splitUploadKey splits what follows the bucket in the result of uploadKey.
func splitUploadKey(record []byte) (key, uploadID string) {
	end := bytes.LastIndexByte(record, 0)
	return strings.ReplaceAll(string(record[:end]), "\x00\xff", "\x00"), string(record[end+1:])
}

func partKey(uploadID string, number int) []byte {
	return fmt.Appendf(nil, "part/%s/%05d", uploadID, number)
}

// garbageKey sorts by when the garbage is due.
func garbageKey(due time.Time, id string) []byte {
	return fmt.Appendf(nil, "garbage/%013d/%s", due.UnixMilli(), id)
}

func (s *store) CreateBucket(_ context.Context, bucket string) error {
	value, err := json.Marshal(s3api.BucketMetadata{Created: time.Now().UTC()})
	if err != nil {
		return err
	}
	// Not a LevelDB transaction: those are slow, and one that fails can block
	// all later writes.
	lock := s.bucketLock(bucket)
	lock.Lock()
	defer lock.Unlock()
	switch err := s.checkBucket(bucket); err {
	case nil:
		return s3api.ErrBucketAlreadyOwnedByYou
	case s3api.ErrNoSuchBucket:
	default:
		return err
	}
	return s.db.Put(bucketKey(bucket), value, durable)
}

func (s *store) DeleteBucket(ctx context.Context, bucket string) error {
	lock := s.bucketLock(bucket)
	lock.Lock()
	defer lock.Unlock()
	switch objects, err := s.ListObjects(ctx, bucket, s3api.ListQuery{Limit: 1}); {
	case err != nil:
		return err
	case len(objects) > 0:
		return s3api.ErrBucketNotEmpty
	}
	return s.discard(ctx, bucket, bucketKey(bucket))
}

// These keep the batches of discard small.
const (
	discardedRecords = 100
	discardedChunks  = 1000
)

// discard makes garbage of all objects and uploads in a bucket that nobody can
// write to, and then deletes a record. It continues where it was interrupted.
func (s *store) discard(ctx context.Context, bucket string, record []byte) error {
	batch := new(leveldb.Batch)
	records, chunks := 0, 0
	written := func(newChunks int) error {
		records++
		chunks += newChunks
		if records < discardedRecords && chunks < discardedChunks {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.db.Write(batch, durable); err != nil {
			return err
		}
		records, chunks = 0, 0
		batch.Reset()
		return nil
	}

	objects := s.db.NewIterator(util.BytesPrefix(objectKey(bucket, "")), nil)
	defer objects.Release()
	for objects.Next() {
		object, err := decode[s3api.ObjectMetadata](objects.Key(), objects.Value())
		if err != nil {
			return err
		}
		if err := putGarbage(batch, s3api.NewGarbage(object.Chunks)); err != nil {
			return err
		}
		batch.Delete(objects.Key())
		if err := written(len(object.Chunks)); err != nil {
			return err
		}
	}
	uploads := s.db.NewIterator(util.BytesPrefix(uploadPrefix(bucket, "")), nil)
	defer uploads.Release()
	for uploads.Next() {
		key, uploadID := splitUploadKey(uploads.Key()[len(uploadPrefix(bucket, "")):])
		if err := s.abortUpload(batch, bucket, key, uploadID); err != nil {
			return err
		}
		if err := written(0); err != nil {
			return err
		}
	}
	if err := errors.Join(objects.Error(), uploads.Error()); err != nil {
		return err
	}
	batch.Delete(record)
	return s.db.Write(batch, durable)
}

func (s *store) GetBucket(_ context.Context, bucket string) (*s3api.BucketMetadata, error) {
	metadata, err := get[s3api.BucketMetadata](s, bucketKey(bucket))
	if err == nil && metadata == nil {
		err = s3api.ErrNoSuchBucket
	}
	if err != nil {
		return nil, err
	}
	metadata.Name = bucket
	return metadata, nil
}

func (s *store) PutObject(_ context.Context, bucket, key string, object *s3api.ObjectMetadata, check func(current *s3api.ObjectMetadata) error) error {
	return s.writeObject(bucket, key, object, check)
}

func (s *store) DeleteObject(_ context.Context, bucket, key string, check func(current *s3api.ObjectMetadata) error) error {
	return s.writeObject(bucket, key, nil, check)
}

// writeObject replaces the object with this key, or removes it if object is nil.
func (s *store) writeObject(bucket, key string, object *s3api.ObjectMetadata, check func(current *s3api.ObjectMetadata) error) error {
	defer s.lock(bucket, key)()
	if err := s.checkBucket(bucket); err != nil {
		return err
	}
	current, err := s.currentObject(bucket, key)
	if err != nil {
		return err
	}
	if check != nil {
		if err := check(current); err != nil {
			return err
		}
	}
	batch := new(leveldb.Batch)
	if err := replaceObject(batch, bucket, key, current, object); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

// currentObject returns nil if there is no object with this key.
func (s *store) currentObject(bucket, key string) (*s3api.ObjectMetadata, error) {
	return get[s3api.ObjectMetadata](s, objectKey(bucket, key))
}

// replaceObject adds to a batch what makes object the one with this key. The
// chunks that only the current one has become garbage. Either can be nil for no
// object.
func replaceObject(batch *leveldb.Batch, bucket, key string, current, object *s3api.ObjectMetadata) error {
	if err := putGarbage(batch, s3api.NewGarbage(s3api.UnusedChunks(current, object))); err != nil {
		return err
	}
	if object != nil {
		return put(batch, objectKey(bucket, key), object)
	}
	if current != nil {
		batch.Delete(objectKey(bucket, key))
	}
	return nil
}

func (s *store) GetObject(_ context.Context, bucket, key string) (*s3api.ObjectMetadata, error) {
	object, err := s.currentObject(bucket, key)
	if err != nil {
		return nil, err
	}
	if err := s.checkBucketOf(bucket, object != nil); err != nil {
		return nil, err
	}
	if object == nil {
		return nil, s3api.ErrNoSuchKey
	}
	return object, nil
}

func (s *store) CreateUpload(_ context.Context, bucket, key, uploadID string, upload *s3api.UploadMetadata) error {
	defer s.lock(bucket, key)()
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
	if err != nil {
		return nil, err
	}
	if err := s.checkBucketOf(bucket, upload != nil); err != nil {
		return nil, err
	}
	if upload == nil {
		return nil, s3api.ErrNoSuchUpload
	}
	return upload, nil
}

func (s *store) PutPart(ctx context.Context, bucket, key, uploadID string, part *s3api.PartMetadata) error {
	defer s.lock(bucket, key)()
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return err
	}
	replaced, err := get[s3api.PartMetadata](s, partKey(uploadID, part.Number))
	if err != nil {
		return err
	}
	batch := new(leveldb.Batch)
	if replaced != nil {
		if err := putGarbage(batch, s3api.NewGarbage(replaced.Chunks)); err != nil {
			return err
		}
	}
	if err := put(batch, partKey(uploadID, part.Number), part); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

func (s *store) CompleteUpload(ctx context.Context, bucket, key, uploadID string, complete func([]*s3api.PartMetadata, *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error)) error {
	defer s.lock(bucket, key)()
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return err
	}
	parts, err := s.listParts(uploadID, 0, math.MaxInt)
	if err != nil {
		return err
	}
	current, err := s.currentObject(bucket, key)
	if err != nil {
		return err
	}
	object, err := complete(parts, current)
	if err != nil {
		return err
	}
	batch := new(leveldb.Batch)
	used, unused := s3api.SplitParts(parts, object)
	for _, part := range used {
		batch.Delete(partKey(uploadID, part.Number))
	}
	if err := endUpload(batch, bucket, key, uploadID, len(unused) > 0); err != nil {
		return err
	}
	if err := replaceObject(batch, bucket, key, current, object); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

func (s *store) AbortUpload(ctx context.Context, bucket, key, uploadID string) error {
	defer s.lock(bucket, key)()
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return err
	}
	batch := new(leveldb.Batch)
	if err := s.abortUpload(batch, bucket, key, uploadID); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

// abortUpload adds to a batch what removes an upload and all its parts.
func (s *store) abortUpload(batch *leveldb.Batch, bucket, key, uploadID string) error {
	parts, err := s.listParts(uploadID, 0, 1)
	if err != nil {
		return err
	}
	return endUpload(batch, bucket, key, uploadID, len(parts) > 0)
}

func (s *store) ListParts(ctx context.Context, bucket, key, uploadID string, after, limit int) ([]*s3api.PartMetadata, error) {
	if _, err := s.GetUpload(ctx, bucket, key, uploadID); err != nil {
		return nil, err
	}
	return s.listParts(uploadID, after, limit)
}

func (s *store) listParts(uploadID string, after, limit int) ([]*s3api.PartMetadata, error) {
	var parts []*s3api.PartMetadata
	err := s.eachPart(uploadID, after, func(part *s3api.PartMetadata) bool {
		parts = append(parts, part)
		return len(parts) < limit
	})
	return parts, err
}

// eachPart calls f for the parts with numbers above after until it returns
// false.
func (s *store) eachPart(uploadID string, after int, f func(part *s3api.PartMetadata) (more bool)) error {
	keys := util.BytesPrefix([]byte("part/" + uploadID + "/"))
	keys.Start = partKey(uploadID, after+1)
	iter := s.db.NewIterator(keys, nil)
	defer iter.Release()
	for more := true; more && iter.Next(); {
		part, err := decode[s3api.PartMetadata](iter.Key(), iter.Value())
		if err != nil {
			return err
		}
		more = f(part)
	}
	return iter.Error()
}

// endUpload removes an upload. If parts are left, they become garbage where they
// are, because together they can be larger than a batch should be.
func endUpload(batch *leveldb.Batch, bucket, key, uploadID string, partsLeft bool) error {
	batch.Delete(uploadKey(bucket, key, uploadID))
	if !partsLeft {
		return nil
	}
	garbage := s3api.NewGarbage(nil)
	return put(batch, garbageKey(garbage.Due, uploadID+"/"), garbage)
}

func put(batch *leveldb.Batch, key []byte, record any) error {
	value, err := json.Marshal(record)
	if err == nil {
		batch.Put(key, value)
	}
	return err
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

// checkBucketOf checks the bucket that a record is in, if it was found. That proves
// that the bucket exists, unless it is for the files of a table, whose records can
// stay for longer.
func (s *store) checkBucketOf(bucket string, found bool) error {
	if found && !s3api.IsTableStorage(bucket) {
		return nil
	}
	return s.checkBucket(bucket)
}
