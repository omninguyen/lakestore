package store_test

import (
	"errors"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omninguyen/lakestore/lake/s3api"
)

func newTableBucket(name string) *s3api.TableBucketMetadata {
	return &s3api.TableBucketMetadata{Name: name, ID: "id of " + name, Created: time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC)}
}

func testTableBuckets(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	if list, err := s.ListTableBuckets(ctx, "", "", math.MaxInt); err != nil || len(list) != 0 {
		t.Errorf("there are table buckets before the first: %v, %v", list, err)
	}
	// It has nothing to do with the bucket of this name.
	want := newTableBucket("bkt")
	if err := s.CreateTableBucket(ctx, want); err != nil {
		t.Fatal(err)
	}
	other := newTableBucket("bkt")
	other.ID = "other"
	if err := s.CreateTableBucket(ctx, other); !errors.Is(err, s3api.ErrTableBucketExists) {
		t.Errorf("CreateTableBucket again: %v", err)
	}
	if got, err := s.GetTableBucket(ctx, "bkt"); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetTableBucket = %v, %v", got, err)
	}
	if got, err := s.GetTableBucket(ctx, "bkt2"); got != nil || !errors.Is(err, s3api.ErrNoSuchTableBucket) {
		t.Errorf("GetTableBucket of a bucket: %v, %v", got, err)
	}

	create := func(name string) {
		if err := s.CreateTableBucket(ctx, newTableBucket(name)); err != nil {
			t.Fatal(err)
		}
	}
	testListNames(t, "-", create, func(prefix, after string, limit int) (names []string, err error) {
		list, err := s.ListTableBuckets(ctx, prefix, after, limit)
		for _, bucket := range list {
			names = append(names, bucket.Name)
			if !reflect.DeepEqual(bucket, newTableBucket(bucket.Name)) {
				t.Errorf("listed %v", bucket)
			}
		}
		return names, err
	})

	if err := s.DeleteTableBucket(ctx, "bkt"); err != nil {
		t.Errorf("DeleteTableBucket: %v", err)
	}
	if err := s.DeleteTableBucket(ctx, "bkt"); !errors.Is(err, s3api.ErrNoSuchTableBucket) {
		t.Errorf("DeleteTableBucket again: %v", err)
	}
	if got, err := s.GetTableBucket(ctx, "bkt"); got != nil || !errors.Is(err, s3api.ErrNoSuchTableBucket) {
		t.Errorf("GetTableBucket of a deleted one: %v, %v", got, err)
	}
	if _, err := s.GetBucket(ctx, "bkt"); err != nil {
		t.Errorf("GetBucket: %v", err)
	}

	// Only one of several can create it, and only one can delete it.
	var created, deleted atomic.Int32
	for range 20 {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if err := s.CreateTableBucket(ctx, want); err == nil {
					created.Add(1)
				} else if !errors.Is(err, s3api.ErrTableBucketExists) {
					t.Errorf("CreateTableBucket: %v", err)
				}
			})
		}
		wg.Wait()
		for range 8 {
			wg.Go(func() {
				if err := s.DeleteTableBucket(ctx, "bkt"); err == nil {
					deleted.Add(1)
				} else if !errors.Is(err, s3api.ErrNoSuchTableBucket) {
					t.Errorf("DeleteTableBucket: %v", err)
				}
			})
		}
		wg.Wait()
	}
	if created.Load() != 20 || deleted.Load() != 20 {
		t.Errorf("created %d times and deleted %d times", created.Load(), deleted.Load())
	}
	if err := s.CreateTableBucket(ctx, newTableBucket("reopened")); err != nil {
		t.Fatal(err)
	}
}

// checkTables checks what is left of the other tests after a restart.
func checkTables(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	want := newTableBucket("reopened")
	if got, err := s.GetTableBucket(ctx, "reopened"); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetTableBucket = %v, %v", got, err)
	}
	if got, err := s.GetTableBucket(ctx, "bkt"); !errors.Is(err, s3api.ErrNoSuchTableBucket) {
		t.Errorf("GetTableBucket of a deleted one: %v, %v", got, err)
	}
}
