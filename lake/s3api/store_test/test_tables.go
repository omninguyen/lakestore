package store_test

import (
	"cmp"
	"errors"
	"math"
	"reflect"
	"runtime"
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
}

func newNamespace(name string) *s3api.NamespaceMetadata {
	return &s3api.NamespaceMetadata{Name: name, ID: "id of " + name, Created: time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC)}
}

func testNamespaces(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for _, name := range []string{"reopened", "reopened-2"} {
		if err := s.CreateTableBucket(ctx, newTableBucket(name)); err != nil {
			t.Fatal(err)
		}
		if list, err := s.ListNamespaces(ctx, name, "", "", 10); err != nil || len(list) != 0 {
			t.Errorf("there are namespaces before the first: %v, %v", list, err)
		}
	}
	want := newNamespace("sales")
	if err := s.CreateNamespace(ctx, "reopened", want); err != nil {
		t.Fatal(err)
	}
	other := newNamespace("sales")
	other.ID = "other"
	if err := s.CreateNamespace(ctx, "reopened", other); !errors.Is(err, s3api.ErrNamespaceExists) {
		t.Errorf("CreateNamespace again: %v", err)
	}
	if got, err := s.GetNamespace(ctx, "reopened", "sales"); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetNamespace = %v, %v", got, err)
	}
	if err := s.CreateNamespace(ctx, "reopened-2", other); err != nil {
		t.Errorf("CreateNamespace in another table bucket: %v", err)
	}
	for _, tt := range []struct {
		bucket, name string
		want         error
	}{
		{"reopened", "sale", s3api.ErrNoSuchNamespace},
		{"reopened", "sales2", s3api.ErrNoSuchNamespace},
		{"missing", "sales", s3api.ErrNoSuchTableBucket},
		{"bkt2", "sales", s3api.ErrNoSuchTableBucket},
	} {
		if got, err := s.GetNamespace(ctx, tt.bucket, tt.name); got != nil || !errors.Is(err, tt.want) {
			t.Errorf("GetNamespace(%q, %q) = %v, %v; want %v", tt.bucket, tt.name, got, err, tt.want)
		}
		if err := s.DeleteNamespace(ctx, tt.bucket, tt.name); !errors.Is(err, tt.want) {
			t.Errorf("DeleteNamespace(%q, %q) = %v; want %v", tt.bucket, tt.name, err, tt.want)
		}
	}
	if err := s.CreateNamespace(ctx, "missing", want); !errors.Is(err, s3api.ErrNoSuchTableBucket) {
		t.Errorf("CreateNamespace in a missing table bucket: %v", err)
	}
	if list, err := s.ListNamespaces(ctx, "missing", "", "", 10); len(list) != 0 || !errors.Is(err, s3api.ErrNoSuchTableBucket) {
		t.Errorf("ListNamespaces in a missing table bucket: %v, %v", list, err)
	}

	create := func(name string) {
		if err := s.CreateNamespace(ctx, "reopened", newNamespace(name)); err != nil {
			t.Fatal(err)
		}
	}
	testListNames(t, "_", create, func(prefix, after string, limit int) (names []string, err error) {
		list, err := s.ListNamespaces(ctx, "reopened", prefix, after, limit)
		for _, namespace := range list {
			names = append(names, namespace.Name)
			if !reflect.DeepEqual(namespace, newNamespace(namespace.Name)) {
				t.Errorf("listed %v", namespace)
			}
		}
		return names, err
	})

	if err := s.DeleteTableBucket(ctx, "reopened-2"); !errors.Is(err, s3api.ErrTableBucketNotEmpty) {
		t.Errorf("DeleteTableBucket with a namespace: %v", err)
	}
	if err := s.DeleteNamespace(ctx, "reopened-2", "sales"); err != nil {
		t.Errorf("DeleteNamespace: %v", err)
	}
	if err := s.DeleteNamespace(ctx, "reopened-2", "sales"); !errors.Is(err, s3api.ErrNoSuchNamespace) {
		t.Errorf("DeleteNamespace again: %v", err)
	}
	if err := s.DeleteTableBucket(ctx, "reopened-2"); err != nil {
		t.Errorf("DeleteTableBucket without namespaces: %v", err)
	}
	if got, err := s.GetNamespace(ctx, "reopened", "sales"); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetNamespace after the deletion of others = %v, %v", got, err)
	}
}

// testCreateDuringDeletion creates namespaces while their table bucket is
// deleted. Either fails.
func testCreateDuringDeletion(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	var deletions, creations int
	for i := range 200 {
		if err := s.CreateTableBucket(ctx, newTableBucket("race")); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var created, deleted error
		wg.Go(func() { created = s.CreateNamespace(ctx, "race", newNamespace("n")) })
		if i%2 == 0 {
			runtime.Gosched()
		}
		deleted = s.DeleteTableBucket(ctx, "race")
		wg.Wait()
		switch {
		case created == nil && errors.Is(deleted, s3api.ErrTableBucketNotEmpty):
			creations++
			if err := cmp.Or(s.DeleteNamespace(ctx, "race", "n"), s.DeleteTableBucket(ctx, "race")); err != nil {
				t.Fatal(err)
			}
		case deleted == nil && errors.Is(created, s3api.ErrNoSuchTableBucket):
			deletions++
		default:
			t.Fatalf("created: %v, deleted: %v", created, deleted)
		}
	}
	t.Logf("%d creations and %d deletions came first", creations, deletions)
}

// checkTables checks what is left of the other tests after a restart.
func checkTables(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	want := newTableBucket("reopened")
	if got, err := s.GetTableBucket(ctx, "reopened"); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetTableBucket = %v, %v", got, err)
	}
	for _, name := range []string{"bkt", "reopened-2"} {
		if got, err := s.GetTableBucket(ctx, name); !errors.Is(err, s3api.ErrNoSuchTableBucket) {
			t.Errorf("GetTableBucket of a deleted one: %v, %v", got, err)
		}
	}
	if got, err := s.GetNamespace(ctx, "reopened", "sales"); err != nil || !reflect.DeepEqual(got, newNamespace("sales")) {
		t.Errorf("GetNamespace = %v, %v", got, err)
	}
}
