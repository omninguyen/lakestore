package leveldb

import (
	"context"
	"crypto/rand"
	"strconv"
	"strings"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/util"

	"github.com/omninguyen/lakestore/lake/s3api"
)

// The ID of garbage is its key without the prefix:
//
//	<due>/<random>             chunks
//	<due>/<upload ID>/         the parts that an upload left
//	<due>/<upload ID>/<number> one of them, which has no record of its own
const garbagePrefix = "garbage/"

// putGarbage adds garbage to a batch, unless it has no chunks.
func putGarbage(batch *leveldb.Batch, garbage *s3api.Garbage) error {
	if len(garbage.Chunks) == 0 {
		return nil
	}
	return put(batch, garbageKey(garbage.Due, rand.Text()), garbage)
}

func (s *store) AddGarbage(_ context.Context, garbage *s3api.Garbage) error {
	batch := new(leveldb.Batch)
	if err := putGarbage(batch, garbage); err != nil {
		return err
	}
	return s.db.Write(batch, durable)
}

func (s *store) ListGarbage(_ context.Context, due time.Time, after string, limit int) ([]*s3api.Garbage, error) {
	keys := util.BytesPrefix([]byte(garbagePrefix))
	keys.Limit = garbageKey(due.Add(time.Millisecond), "")
	upload, _, lastPart := splitPartID(after)
	if lastPart != 0 {
		keys.Start = []byte(garbagePrefix + upload) // it may have more parts
	} else if after != "" {
		keys.Start = []byte(garbagePrefix + after + "\x00")
	}
	iter := s.db.NewIterator(keys, nil)
	defer iter.Release()
	var list []*s3api.Garbage
	add := func(id string, garbage *s3api.Garbage) (more bool) {
		garbage.ID = id
		list = append(list, garbage)
		limit -= max(1, len(garbage.Chunks))
		return limit > 0
	}
	for more := limit > 0; more && iter.Next(); {
		garbage, err := decode[s3api.Garbage](iter.Key(), iter.Value())
		if err != nil {
			return nil, err
		}
		id := string(iter.Key()[len(garbagePrefix):])
		if strings.HasSuffix(id, "/") {
			if id != upload {
				lastPart = 0
			}
			_, uploadID, _ := splitPartID(id)
			err := s.eachPart(uploadID, lastPart, func(part *s3api.PartMetadata) bool {
				more = add(id+strconv.Itoa(part.Number), &s3api.Garbage{Due: garbage.Due, Chunks: part.Chunks})
				return more
			})
			if err != nil {
				return nil, err
			}
		}
		if more {
			more = add(id, garbage)
		}
	}
	return list, iter.Error()
}

func (s *store) UpdateGarbage(_ context.Context, garbage []*s3api.Garbage) error {
	batch := new(leveldb.Batch)
	var uploads []string
	for _, garbage := range garbage {
		key := []byte(garbagePrefix + garbage.ID)
		if _, uploadID, number := splitPartID(garbage.ID); number != 0 {
			key = partKey(uploadID, number)
		} else if uploadID != "" {
			uploads = append(uploads, garbage.ID)
			continue
		}
		exists, err := s.db.Has(key, nil)
		if err != nil {
			return err
		}
		if !exists {
			continue
		}
		batch.Delete(key)
		if err := putGarbage(batch, garbage); err != nil {
			return err
		}
	}
	if err := s.db.Write(batch, durable); err != nil {
		return err
	}
	for _, id := range uploads {
		_, uploadID, _ := splitPartID(id)
		parts, err := s.listParts(uploadID, 0, 1)
		if err != nil {
			return err
		}
		if len(parts) > 0 {
			continue // without the record, nothing would know of them
		}
		if err := s.db.Delete([]byte(garbagePrefix+id), durable); err != nil {
			return err
		}
	}
	return nil
}

// splitPartID splits the ID of a part into that of all parts of the upload, the
// upload ID, and the number, which is 0 in the ID of all parts. The upload ID is
// empty in the ID of other garbage.
func splitPartID(id string) (upload, uploadID string, number int) {
	due, rest, _ := strings.Cut(id, "/")
	uploadID, last, ok := strings.Cut(rest, "/")
	if !ok {
		return "", "", 0
	}
	number, _ = strconv.Atoi(last)
	return due + "/" + uploadID + "/", uploadID, number
}
