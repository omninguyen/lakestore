package store_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"strings"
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
	return &s3api.NamespaceMetadata{Name: name, ID: "id of " + name, Created: time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC), Owner: "alice"}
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

// newTable returns a table whose ID and bucket have this number, which no other
// table had.
func newTable(namespace, name string, id int) *s3api.TableMetadata {
	return &s3api.TableMetadata{
		Namespace:    namespace,
		Name:         name,
		ID:           fmt.Sprint("id-", id),
		Created:      time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC),
		Modified:     time.Date(2026, 1, 3, 3, 4, 5, 678, time.UTC),
		VersionToken: fmt.Sprint("token-", id),
		Bucket:       fmt.Sprintf("storage-%d--table-s3", id),
	}
}

// createTable creates a table and checks that the store knows it.
func createTable(t *testing.T, s s3api.MetadataStore, bucket, namespace, name string, id int) *s3api.TableMetadata {
	t.Helper()
	created := newTable(namespace, name, id)
	if err := s.CreateTable(t.Context(), bucket, created); err != nil {
		t.Fatal(err)
	}
	want := newTable(namespace, name, id)
	want.NamespaceID = "id of " + namespace
	if !reflect.DeepEqual(created, want) {
		t.Errorf("created %+v, want %+v", created, want)
	}
	checkTable(t, s, bucket, want)
	return want
}

func checkTable(t *testing.T, s s3api.MetadataStore, bucket string, want *s3api.TableMetadata) {
	t.Helper()
	if got, err := s.GetTable(t.Context(), bucket, want.Namespace, want.Name); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetTable = %+v, %v; want %+v", got, err, want)
	}
	if got, err := s.GetTableByID(t.Context(), bucket, want.ID); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetTableByID = %+v, %v; want %+v", got, err, want)
	}
}

func testTables(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	if err := s.CreateTableBucket(ctx, newTableBucket("tables")); err != nil {
		t.Fatal(err)
	}
	for _, namespace := range []string{"sales", "sales_eu"} {
		if err := s.CreateNamespace(ctx, "tables", newNamespace(namespace)); err != nil {
			t.Fatal(err)
		}
	}
	orders := createTable(t, s, "tables", "sales", "orders", 1)
	createTable(t, s, "tables", "sales_eu", "orders", 2)
	inOther := createTable(t, s, "reopened", "sales", "orders", 3)
	if err := s.CreateTable(ctx, "tables", newTable("sales", "orders", 4)); !errors.Is(err, s3api.ErrTableExists) {
		t.Errorf("CreateTable again: %v", err)
	}
	checkTable(t, s, "tables", orders)

	for _, tt := range []struct {
		bucket, namespace, name string
		want                    error
	}{
		{"tables", "sales", "order", s3api.ErrNoSuchTable},
		{"tables", "sales", "orders2", s3api.ErrNoSuchTable},
		{"tables", "sale", "orders", s3api.ErrNoSuchNamespace},
		{"missing", "sales", "orders", s3api.ErrNoSuchTableBucket},
	} {
		if got, err := s.GetTable(ctx, tt.bucket, tt.namespace, tt.name); got != nil || !errors.Is(err, tt.want) {
			t.Errorf("GetTable(%q, %q, %q) = %v, %v; want %v", tt.bucket, tt.namespace, tt.name, got, err, tt.want)
		}
		called := false
		err := s.DeleteTable(ctx, tt.bucket, tt.namespace, tt.name, func(*s3api.TableMetadata) error { called = true; return nil })
		if !errors.Is(err, tt.want) || called {
			t.Errorf("DeleteTable(%q, %q, %q) = %v, checked: %t; want %v", tt.bucket, tt.namespace, tt.name, err, called, tt.want)
		}
		if errors.Is(tt.want, s3api.ErrNoSuchTable) {
			continue
		}
		if err := s.CreateTable(ctx, tt.bucket, newTable(tt.namespace, tt.name, 4)); !errors.Is(err, tt.want) {
			t.Errorf("CreateTable(%q, %q, %q) = %v; want %v", tt.bucket, tt.namespace, tt.name, err, tt.want)
		}
	}
	for bucket, want := range map[string]error{"tables": s3api.ErrNoSuchTable, "missing": s3api.ErrNoSuchTableBucket} {
		if got, err := s.GetTableByID(ctx, bucket, "id-3"); got != nil || !errors.Is(err, want) {
			t.Errorf("GetTableByID in %s = %v, %v; want %v", bucket, got, err, want)
		}
	}
	if _, err := s.GetBucket(ctx, "storage-4--table-s3"); !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("a table that was not created has a bucket: %v", err)
	}

	refused := errors.New("refused")
	testUpdateTable(t, s, orders, refused)
	err := s.DeleteTable(ctx, "tables", "sales", "orders", func(table *s3api.TableMetadata) error {
		if !reflect.DeepEqual(table, orders) {
			t.Errorf("checked %+v", table)
		}
		return refused
	})
	if !errors.Is(err, refused) {
		t.Errorf("DeleteTable: %v", err)
	}
	checkTable(t, s, "tables", orders)
	if err := s.DeleteNamespace(ctx, "tables", "sales"); !errors.Is(err, s3api.ErrNamespaceNotEmpty) {
		t.Errorf("DeleteNamespace with a table: %v", err)
	}
	if err := s.DeleteTable(ctx, "tables", "sales", "orders", func(*s3api.TableMetadata) error { return nil }); err != nil {
		t.Errorf("DeleteTable: %v", err)
	}
	if got, err := s.GetTableByID(ctx, "tables", "id-1"); !errors.Is(err, s3api.ErrNoSuchTable) {
		t.Errorf("GetTableByID of a deleted table: %v, %v", got, err)
	}
	if err := s.DeleteTable(ctx, "tables", "sales", "orders", nil); !errors.Is(err, s3api.ErrNoSuchTable) {
		t.Errorf("DeleteTable again: %v", err)
	}
	checkTable(t, s, "reopened", inOther)
	createTable(t, s, "tables", "sales", "orders", 5)
	if got, err := s.GetTableByID(ctx, "tables", "id-1"); !errors.Is(err, s3api.ErrNoSuchTable) {
		t.Errorf("GetTableByID of a table that was replaced: %v, %v", got, err)
	}
	if err := s.DeleteTable(ctx, "tables", "sales", "orders", nil); err != nil {
		t.Errorf("DeleteTable of the new table: %v", err)
	}
	if err := s.DeleteNamespace(ctx, "tables", "sales"); err != nil {
		t.Errorf("DeleteNamespace without tables: %v", err)
	}
	if err := s.DiscardDeletedTables(ctx); err != nil {
		t.Error(err)
	}
	checkGarbage(t, s, "metadata", "first metadata")
}

// testUpdateTable changes tables/sales/orders and undoes that. There is the same
// table in the namespace sales_eu.
func testUpdateTable(t *testing.T, s s3api.MetadataStore, orders *s3api.TableMetadata, refused error) {
	ctx := t.Context()
	createTable(t, s, "tables", "sales", "customers", 6)
	set := func(namespace, name string) func(*s3api.TableMetadata) error {
		return func(table *s3api.TableMetadata) error {
			table.Namespace, table.Name = namespace, name
			return nil
		}
	}
	for name, tt := range map[string]struct {
		bucket, namespace, name string
		update                  func(*s3api.TableMetadata) error
		want                    error
	}{
		"refused":             {"tables", "sales", "orders", func(table *s3api.TableMetadata) error { table.VersionToken = "new"; return refused }, refused},
		"existing table":      {"tables", "sales", "orders", set("sales", "customers"), s3api.ErrTableExists},
		"existing, elsewhere": {"tables", "sales", "orders", set("sales_eu", "orders"), s3api.ErrTableExists},
		"missing namespace":   {"tables", "sales", "orders", set("eu", "orders"), s3api.ErrNoSuchNamespace},
		"missing table":       {"tables", "sales", "order", set("sales", "orders2"), s3api.ErrNoSuchTable},
		"no namespace":        {"tables", "eu", "orders", set("sales", "orders2"), s3api.ErrNoSuchNamespace},
		"no table bucket":     {"missing", "sales", "orders", set("sales", "orders2"), s3api.ErrNoSuchTableBucket},
	} {
		if err := s.UpdateTable(ctx, tt.bucket, tt.namespace, tt.name, tt.update); !errors.Is(err, tt.want) {
			t.Errorf("UpdateTable, %s: %v, want %v", name, err, tt.want)
		}
		checkTable(t, s, "tables", orders)
	}

	for _, change := range []func(*s3api.TableMetadata){
		func(table *s3api.TableMetadata) { table.MetadataLocation = "s3://a/ả.metadata.json" },
		func(table *s3api.TableMetadata) { table.Modified, table.VersionToken = table.Modified.Add(1), "next" },
		func(table *s3api.TableMetadata) { table.Name, table.VersionToken = "orders2", "renamed" },
		func(table *s3api.TableMetadata) { table.Namespace = "sales_eu" },
	} {
		old, want := *orders, *orders
		change(&want)
		err := s.UpdateTable(ctx, "tables", old.Namespace, old.Name, func(table *s3api.TableMetadata) error {
			if !reflect.DeepEqual(table, &old) {
				t.Errorf("UpdateTable got %+v, want %+v", table, old)
			}
			change(table)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		want.NamespaceID = "id of " + want.Namespace
		checkTable(t, s, "tables", &want)
		if got, err := s.GetTable(ctx, "tables", old.Namespace, old.Name); (old.Namespace != want.Namespace || old.Name != want.Name) && !errors.Is(err, s3api.ErrNoSuchTable) {
			t.Errorf("the renamed table is still there: %v, %v", got, err)
		}
		*orders = want
	}
	if err := s.UpdateTable(ctx, "tables", "sales_eu", "orders2", set("sales", "orders")); err != nil {
		t.Error(err)
	}
	orders.Namespace, orders.Name, orders.NamespaceID = "sales", "orders", "id of sales"
	checkTable(t, s, "tables", orders)
	if err := s.DeleteTable(ctx, "tables", "sales", "customers", nil); err != nil {
		t.Error(err)
	}

	testMetadataFile(t, s, orders, refused)

	// None of the changes at the same time is lost.
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for range 5 {
				if err := s.UpdateTable(ctx, "tables", "sales", "orders", func(table *s3api.TableMetadata) error { table.MetadataLocation += "+"; return nil }); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	orders.MetadataLocation += strings.Repeat("+", 50)
	checkTable(t, s, "tables", orders)
}

// testMetadataFile adds files to the bucket of tables/sales/orders together with
// changes to the table.
func testMetadataFile(t *testing.T, s s3api.MetadataStore, orders *s3api.TableMetadata, refused error) {
	ctx := t.Context()
	file := NewObject("metadata")
	set := func(location string, err error) func(*s3api.TableMetadata) error {
		return func(table *s3api.TableMetadata) error {
			table.MetadataLocation, table.MetadataFile = location, file
			return err
		}
	}
	location := "s3://" + orders.Bucket + "/metadata/ả.metadata.json"
	if err := s.UpdateTable(ctx, "tables", "sales", "orders", set(location, refused)); !errors.Is(err, refused) {
		t.Errorf("UpdateTable: %v", err)
	}
	if got, err := s.GetObject(ctx, orders.Bucket, "metadata/ả.metadata.json"); !errors.Is(err, s3api.ErrNoSuchKey) {
		t.Errorf("the file of a change that was refused is there: %v, %v", got, err)
	}
	if err := s.UpdateTable(ctx, "tables", "sales", "orders", set(location, nil)); err != nil {
		t.Fatal(err)
	}
	orders.MetadataLocation = location
	checkTable(t, s, "tables", orders)
	if got, err := s.GetObject(ctx, orders.Bucket, "metadata/ả.metadata.json"); err != nil || !reflect.DeepEqual(got, file) {
		t.Errorf("the file is %+v, %v; want %+v", got, err, file)
	}

	table := newTable("sales", "with_file", 7)
	table.MetadataLocation, table.MetadataFile = "s3://"+table.Bucket+"/a.metadata.json", NewObject("first metadata")
	if err := s.CreateTable(ctx, "tables", table); err != nil {
		t.Fatal(err)
	}
	again := newTable("sales", "with_file", 8)
	again.MetadataLocation, again.MetadataFile = "s3://"+again.Bucket+"/a.metadata.json", file
	if err := s.CreateTable(ctx, "tables", again); !errors.Is(err, s3api.ErrTableExists) {
		t.Errorf("CreateTable again: %v", err)
	}
	if got, err := s.GetObject(ctx, table.Bucket, "a.metadata.json"); err != nil || !reflect.DeepEqual(got, table.MetadataFile) {
		t.Errorf("the file of a new table is %+v, %v; want %+v", got, err, table.MetadataFile)
	}
	if err := s.DeleteTable(ctx, "tables", "sales", "with_file", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetObject(ctx, table.Bucket, "a.metadata.json"); !errors.Is(err, s3api.ErrNoSuchBucket) {
		t.Errorf("the file of a deleted table: %v, %v", got, err)
	}
}

// testListTables compares lists with those of a simple search.
func testListTables(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	for _, bucket := range []string{"list", "list-2"} {
		if err := s.CreateTableBucket(ctx, newTableBucket(bucket)); err != nil {
			t.Fatal(err)
		}
	}
	list := func(query s3api.TablesQuery) (names [][2]string, err error) {
		tables, err := s.ListTables(ctx, "list", query)
		for _, table := range tables {
			names = append(names, [2]string{table.Namespace, table.Name})
			if got, err := s.GetTable(ctx, "list", table.Namespace, table.Name); err != nil || !reflect.DeepEqual(got, table) {
				t.Errorf("listed %+v, but it is %+v, %v", table, got, err)
			}
		}
		return names, err
	}
	if names, err := list(s3api.TablesQuery{Limit: 9}); err != nil || names != nil {
		t.Errorf("tables before the first: %v, %v", names, err)
	}

	texts := []string{"a", "a0", "a_", "aa", "ab", "ab0", "b", "z", "zz"}
	namespaces := []string{"0", "a", "a0", "a_", "ab", "none", "zz"}
	var all [][2]string
	for i, namespace := range namespaces {
		for _, bucket := range []string{"list", "list-2"} {
			if err := s.CreateNamespace(ctx, bucket, newNamespace(namespace)); err != nil {
				t.Fatal(err)
			}
		}
		if namespace == "none" {
			continue
		}
		createTable(t, s, "list-2", namespace, "other", 100+i)
		for j, name := range texts {
			if (i+j)%4 != 0 {
				createTable(t, s, "list", namespace, name, 200+10*i+j)
				all = append(all, [2]string{namespace, name})
			}
		}
	}
	none := ""
	for _, namespace := range append(namespaces, none) {
		for _, prefix := range append(texts, none, "0", "zzz") {
			for _, after := range append(all, [2]string{}, [2]string{"a", "a1"}, [2]string{"a1", "a"}, [2]string{"zzz", "a"}) {
				for _, limit := range []int{1, 3, 1000} {
					var want [][2]string
					for _, name := range all {
						if (namespace == none || name[0] == namespace) && strings.HasPrefix(name[1], prefix) && slices.Compare(name[:], after[:]) > 0 && len(want) < limit {
							want = append(want, name)
						}
					}
					query := s3api.TablesQuery{Namespace: namespace, Prefix: prefix, AfterNamespace: after[0], AfterName: after[1], Limit: limit}
					if got, err := list(query); err != nil || !slices.Equal(got, want) {
						t.Fatalf("ListTables(%+v) = %v, %v; want %v", query, got, err, want)
					}
				}
			}
		}
	}
	if names, err := list(s3api.TablesQuery{Namespace: "a1", Limit: 9}); names != nil || !errors.Is(err, s3api.ErrNoSuchNamespace) {
		t.Errorf("tables in a missing namespace: %v, %v", names, err)
	}
	for _, namespace := range []string{"", "a"} {
		if tables, err := s.ListTables(ctx, "missing", s3api.TablesQuery{Namespace: namespace, Limit: 9}); tables != nil || !errors.Is(err, s3api.ErrNoSuchTableBucket) {
			t.Errorf("tables in a missing table bucket: %v, %v", tables, err)
		}
	}
}

// interrupted is a context that is cancelled once it was asked a number of times.
type interrupted struct {
	context.Context
	left int
}

func (c *interrupted) Err() error {
	if c.left--; c.left < 0 {
		return context.Canceled
	}
	return nil
}

// A table has a bucket for its files, which goes with it.
func testTableStorage(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	// The name of one begins like that of the other.
	createTable(t, s, "reopened", "sales", "gone", 550)
	createTable(t, s, "reopened", "sales", "stays", 55)
	const gone, stays = "storage-550--table-s3", "storage-55--table-s3"
	if bucket, err := s.GetBucket(ctx, gone); err != nil || bucket.Name != gone || !bucket.Created.Equal(newTable("", "", 0).Created) {
		t.Errorf("GetBucket: %v, %v", bucket, err)
	}
	if buckets, err := s.ListBuckets(ctx, "storage-", "", 9); err != nil || len(buckets) != 0 {
		t.Errorf("ListBuckets has the storage of tables: %v, %v", buckets, err)
	}

	var written []string
	add := func(bucket, key, etag string, chunks int) {
		t.Helper()
		object := NewObject(etag)
		for i := range chunks {
			object.Chunks = append(object.Chunks, NewObject(fmt.Sprintf("%s-%d", etag, i)).Chunks...)
			written = append(written, fmt.Sprintf("%s-%d", etag, i))
		}
		if err := s.PutObject(ctx, bucket, key, object, nil); err != nil {
			t.Fatal(err)
		}
		written = append(written, etag)
	}
	addUpload := func(bucket, key string, id int, etags ...string) {
		t.Helper()
		if err := s.CreateUpload(ctx, bucket, key, uploadID(id), newUpload("")); err != nil {
			t.Fatal(err)
		}
		for i, etag := range etags {
			if err := s.PutPart(ctx, bucket, key, uploadID(id), newPart(i+1, etag)); err != nil {
				t.Fatal(err)
			}
		}
		written = append(written, etags...)
	}
	add(stays, "data/0", "stays", 0)
	addUpload(stays, "data/1", 900, "stays too")
	written = nil
	for i := range 250 { // more than fit in a write
		add(gone, fmt.Sprint("data/", i), fmt.Sprint("file", i), 0)
	}
	add(gone, "large", "large", 700)
	add(gone, "larger", "larger", 1500)
	for i := range 120 {
		addUpload(gone, fmt.Sprint("data/", i%7), 901+i, fmt.Sprint("part", i), fmt.Sprint("part2-", i))
	}
	if err := s.DiscardDeletedTables(ctx); err != nil {
		t.Fatal(err)
	}
	checkGarbage(t, s)
	if err := s.DeleteTable(ctx, "reopened", "sales", "gone", nil); err != nil {
		t.Fatal(err)
	}

	isGone := func(when string) {
		t.Helper()
		_, getErr := s.GetObject(ctx, gone, "data/0")
		_, missingErr := s.GetObject(ctx, gone, "missing")
		_, bucketErr := s.GetBucket(ctx, gone)
		_, uploadErr := s.GetUpload(ctx, gone, "data/0", uploadID(901))
		_, partsErr := s.ListParts(ctx, gone, "data/0", uploadID(901), 0, 9)
		_, listErr := s.ListObjects(ctx, gone, s3api.ListQuery{Limit: 9})
		_, uploadsErr := s.ListUploads(ctx, gone, s3api.ListQuery{Limit: 9}, "")
		for name, err := range map[string]error{
			"GetObject":              getErr,
			"GetObject, missing key": missingErr,
			"GetBucket":              bucketErr,
			"GetUpload":              uploadErr,
			"ListParts":              partsErr,
			"ListObjects":            listErr,
			"ListUploads":            uploadsErr,
			"DeleteBucket":           s.DeleteBucket(ctx, gone),
			"PutObject":              s.PutObject(ctx, gone, "data/0", NewObject("late"), nil),
			"DeleteObject":           s.DeleteObject(ctx, gone, "data/0", nil),
			"CreateUpload":           s.CreateUpload(ctx, gone, "data/0", uploadID(899), newUpload("")),
			"PutPart":                s.PutPart(ctx, gone, "data/0", uploadID(901), newPart(3, "late")),
			"AbortUpload":            s.AbortUpload(ctx, gone, "data/0", uploadID(901)),
			"CompleteUpload": s.CompleteUpload(ctx, gone, "data/0", uploadID(901), func([]*s3api.PartMetadata, *s3api.ObjectMetadata) (*s3api.ObjectMetadata, error) {
				return NewObject("late"), nil
			}),
		} {
			if !errors.Is(err, s3api.ErrNoSuchBucket) {
				t.Errorf("%s %s: %v", name, when, err)
			}
		}
	}
	isGone("after the deletion")
	// Whatever interrupts this, it goes on where it was.
	interruptions := 0
	for ; ; interruptions++ {
		err := s.DiscardDeletedTables(&interrupted{ctx, 1})
		if err == nil {
			break
		}
		if !errors.Is(err, context.Canceled) || interruptions > 100 {
			t.Fatalf("DiscardDeletedTables: %v", err)
		}
	}
	if interruptions < 4 {
		t.Errorf("everything was discarded in %d batches", interruptions+1)
	}
	isGone("after the files were discarded")
	checkGarbage(t, s, written...)
	if err := s.DiscardDeletedTables(ctx); err != nil {
		t.Error(err)
	}
	checkGarbage(t, s)
	if got, err := s.GetObject(ctx, stays, "data/0"); err != nil || got.ETag != "stays" {
		t.Errorf("a file of another table: %v, %v", got, err)
	}
	if parts, err := s.ListParts(ctx, stays, "data/1", uploadID(900), 0, 9); err != nil || len(parts) != 1 {
		t.Errorf("an upload to another table: %v, %v", parts, err)
	}
}

// Whatever is written while a table is deleted becomes garbage, or is refused.
func testDeleteTableDuringWrites(t *testing.T, s s3api.MetadataStore) {
	ctx := t.Context()
	checkGarbage(t, s)
	var written []string
	refused := 0
	for round := range 20 {
		id := 300 + round
		createTable(t, s, "reopened", "sales", "race", id)
		bucket := fmt.Sprintf("storage-%d--table-s3", id)
		var mu sync.Mutex
		done := func(etag string, err error) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				written = append(written, etag)
			case errors.Is(err, s3api.ErrNoSuchBucket):
				refused++
			default:
				t.Error(err)
			}
		}
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Go(func() {
				for i := range 10 {
					etag := fmt.Sprintf("race%d-%d-%d", round, w, i)
					if w%2 == 0 {
						done(etag, s.PutObject(ctx, bucket, etag, NewObject(etag), nil))
						continue
					}
					id := uploadID(2000 + 100*round + 10*w + i)
					err := s.CreateUpload(ctx, bucket, etag, id, newUpload(""))
					if err == nil {
						err = s.PutPart(ctx, bucket, etag, id, newPart(1, etag))
					}
					done(etag, err)
				}
			})
		}
		for i := 0; i < round*50; i++ {
			runtime.Gosched()
		}
		if err := s.DeleteTable(ctx, "reopened", "sales", "race", nil); err != nil {
			t.Error(err)
		}
		if err := s.DiscardDeletedTables(ctx); err != nil {
			t.Error(err)
		}
		wg.Wait()
	}
	t.Logf("%d writes, %d refused", len(written), refused)
	checkGarbage(t, s, written...)

	// The next process discards these.
	for i := range 3 {
		createTable(t, s, "reopened", "sales", "left", 70+i)
		bucket := fmt.Sprintf("storage-%d--table-s3", 70+i)
		if err := s.PutObject(ctx, bucket, "k", NewObject(fmt.Sprint("left", i)), nil); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteTable(ctx, "reopened", "sales", "left", nil); err != nil {
			t.Fatal(err)
		}
	}
}

// testCreateDuringDeletion creates namespaces while their table bucket is
// deleted, and tables while their namespace is. Either fails.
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

	if err := s.CreateTableBucket(ctx, newTableBucket("race")); err != nil {
		t.Fatal(err)
	}
	for i := range 200 {
		if err := s.CreateNamespace(ctx, "race", newNamespace("n")); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var created, deleted error
		wg.Go(func() { created = s.CreateTable(ctx, "race", newTable("n", "t", 1000+i)) })
		if i%2 == 0 {
			runtime.Gosched()
		}
		deleted = s.DeleteNamespace(ctx, "race", "n")
		wg.Wait()
		switch {
		case created == nil && errors.Is(deleted, s3api.ErrNamespaceNotEmpty):
			if err := cmp.Or(s.DeleteTable(ctx, "race", "n", "t", nil), s.DeleteNamespace(ctx, "race", "n")); err != nil {
				t.Fatal(err)
			}
		case deleted == nil && errors.Is(created, s3api.ErrNoSuchNamespace):
		default:
			t.Fatalf("created: %v, deleted: %v", created, deleted)
		}
	}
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
	orders := newTable("sales", "orders", 3)
	orders.NamespaceID = "id of sales"
	checkTable(t, s, "reopened", orders)
	if got, err := s.GetTable(ctx, "reopened", "sales", "left"); !errors.Is(err, s3api.ErrNoSuchTable) {
		t.Errorf("GetTable of a deleted one: %v, %v", got, err)
	}
	if err := s.DiscardDeletedTables(ctx); err != nil {
		t.Fatal(err)
	}
	checkGarbage(t, s, "left0", "left1", "left2")
}
