package leveldb

import (
	"context"

	"github.com/syndtr/goleveldb/leveldb/util"

	"github.com/omninguyen/lakestore/lake/s3api"
)

func (s *store) ListBuckets(_ context.Context, prefix, after string, limit int) ([]*s3api.BucketMetadata, error) {
	var list []*s3api.BucketMetadata
	nameStart := len(bucketKey(""))
	iter := s.db.NewIterator(util.BytesPrefix(bucketKey(prefix)), nil)
	defer iter.Release()
	for more := iter.Seek(bucketKey(first(prefix, after))); more && len(list) < limit; more = iter.Next() {
		bucket, err := decode[s3api.BucketMetadata](iter.Key(), iter.Value())
		if err != nil {
			return nil, err
		}
		bucket.Name = string(iter.Key()[nameStart:])
		list = append(list, bucket)
	}
	return list, iter.Error()
}

func (s *store) ListObjects(_ context.Context, bucket string, query s3api.ListQuery) ([]*s3api.ListedObject, error) {
	var list []*s3api.ListedObject
	keyStart := len(objectKey(bucket, ""))
	iter := s.db.NewIterator(util.BytesPrefix(objectKey(bucket, query.Prefix)), nil)
	defer iter.Release()
	for more := iter.Seek(objectKey(bucket, first(query.Prefix, query.After))); more && len(list) < query.Limit; {
		key := string(iter.Key()[keyStart:])
		if prefix, ok := query.CommonPrefix(key); ok {
			if prefix > query.After {
				list = append(list, &s3api.ListedObject{Key: prefix, CommonPrefix: true})
			}
			// There can be many keys with this prefix, so do not read them.
			more = iter.Seek(util.BytesPrefix(objectKey(bucket, prefix)).Limit)
			continue
		}
		object, err := decode[s3api.ListedObject](iter.Key(), iter.Value())
		if err != nil {
			return nil, err
		}
		object.Key = key
		list = append(list, object)
		more = iter.Next()
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, s.checkBucket(bucket)
	}
	return list, nil
}

func (s *store) ListUploads(_ context.Context, bucket string, query s3api.ListQuery, afterID string) ([]*s3api.ListedUpload, error) {
	var list []*s3api.ListedUpload
	keyStart := len(uploadPrefix(bucket, ""))
	keys := util.BytesPrefix(uploadPrefix(bucket, query.Prefix))
	start := keys.Start
	if query.After >= query.Prefix && afterID != "" {
		start = uploadKey(bucket, query.After, first("", afterID))
	} else if query.After >= query.Prefix {
		start = uploadKey(bucket, query.After, "\xff") // after all uploads of this key
	}
	iter := s.db.NewIterator(keys, nil)
	defer iter.Release()
	for more := iter.Seek(start); more && len(list) < query.Limit; {
		key, uploadID := splitUploadKey(iter.Key()[keyStart:])
		if prefix, ok := query.CommonPrefix(key); ok {
			if prefix > query.After {
				list = append(list, &s3api.ListedUpload{Key: prefix, CommonPrefix: true})
			}
			more = iter.Seek(util.BytesPrefix(uploadPrefix(bucket, prefix)).Limit)
			continue
		}
		upload, err := decode[s3api.ListedUpload](iter.Key(), iter.Value())
		if err != nil {
			return nil, err
		}
		upload.Key, upload.UploadID = key, uploadID
		list = append(list, upload)
		more = iter.Next()
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, s.checkBucket(bucket)
	}
	return list, nil
}

// first returns the first text that can begin with prefix and sort after the
// text after.
func first(prefix, after string) string {
	return max(prefix, after+"\x00")
}
