package s3api

import (
	"net/url"
	"reflect"
	"testing"
)

func TestIcebergListTables(t *testing.T) {
	g := newTablesGateway(t)
	path := "/v1/" + g.createTableBucket(t, "lake") + "/namespaces/"
	for _, namespace := range []string{"a", "b", "empty"} {
		if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: namespace}); err != nil {
			t.Fatal(err)
		}
	}
	g.createTable(t, "lake", "a", "x")
	g.createTable(t, "lake", "b", "x1")
	g.createTable(t, "lake", "b", "x2")
	type page struct {
		Token       string             `json:"next-page-token"`
		Identifiers []icebergTableName `json:"identifiers"`
	}
	list := func(path, kind string) (got page) {
		t.Helper()
		resp, body := g.iceberg(t, "GET", path, "")
		checkIceberg(t, path, resp, body, kind, &got)
		return got
	}
	x1, x2 := icebergTableName{[]string{"b"}, "x1"}, icebergTableName{[]string{"b"}, "x2"}
	if got := list(path+"b/tables", ""); !reflect.DeepEqual(got, page{"", []icebergTableName{x1, x2}}) {
		t.Errorf("list: %+v", got)
	}
	first := list(path+"b/tables?pageToken=&pageSize=1", "")
	if last := list(path+"b/tables?pageSize=1&pageToken="+first.Token, ""); !reflect.DeepEqual(first.Identifiers, []icebergTableName{x1}) || !reflect.DeepEqual(last, page{"", []icebergTableName{x2}}) {
		t.Errorf("two pages: %+v, %+v", first, last)
	}
	if got := list(path+"empty/tables", ""); got.Identifiers == nil || len(got.Identifiers) != 0 {
		t.Errorf("none: %+v", got)
	}
	list(path+"c/tables", "NoSuchNamespaceException")
	list(path+"B/tables", "NoSuchNamespaceException")
	list(path+"b/tables?pageSize=a", "BadRequestException")
	list("/v1/"+url.PathEscape(testTableBucketARN("missing"))+"/namespaces/b/tables", "NoSuchWarehouseException")
}

func TestIcebergDropTable(t *testing.T) {
	g := newTablesGateway(t)
	path := "/v1/" + url.PathEscape(testTableBucketARN("lake")) + "/namespaces/sales/tables/"
	g.createNamespace(t, "lake", "sales")
	table := g.createTable(t, "lake", "sales", "orders")
	resp, body := g.iceberg(t, "HEAD", path+"orders", "")
	checkIceberg(t, "exists", resp, body, "", nil)
	for _, query := range []string{"", "?purgeRequested=false", "?purgeRequested=yes"} {
		resp, body = g.iceberg(t, "DELETE", path+"orders"+query, "")
		checkIceberg(t, "drop with "+query, resp, body, "BadRequestException", nil)
	}
	if _, err := g.store.GetBucket(t.Context(), table.Bucket); err != nil {
		t.Error(err)
	}
	// Python writes True.
	resp, body = g.iceberg(t, "DELETE", path+"orders?purgeRequested=True", "")
	checkIceberg(t, "drop", resp, body, "", nil)
	if _, err := g.store.GetBucket(t.Context(), table.Bucket); err == nil {
		t.Error("the files of the table are still there")
	}
	missing := "/v1/" + url.PathEscape(testTableBucketARN("missing")) + "/namespaces/sales/tables/orders"
	for _, method := range []string{"HEAD", "DELETE"} {
		for path, kind := range map[string]string{
			path + "orders": "NoSuchTableException",
			path + "Orders": "NoSuchTableException",
			"/v1/" + url.PathEscape(testTableBucketARN("lake")) + "/namespaces/eu/tables/orders":         "NoSuchTableException",
			"/v1/" + url.PathEscape(testTableBucketARN("lake")) + "/namespaces/sales%1Feu/tables/orders": "NoSuchTableException",
			missing:                       "NoSuchWarehouseException",
			"/v1/a/namespaces/b/tables/c": "BadRequestException",
		} {
			resp, body = g.iceberg(t, method, path+"?purgeRequested=true", "")
			checkIceberg(t, method+" "+path, resp, body, kind, nil)
		}
	}
}

func TestIcebergRenameTable(t *testing.T) {
	g := newTablesGateway(t)
	g.createNamespace(t, "lake", "sales")
	if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: "eu", ID: "id-of-eu"}); err != nil {
		t.Fatal(err)
	}
	g.createTable(t, "lake", "sales", "orders")
	g.createTable(t, "lake", "sales", "other")
	path := "/v1/" + url.PathEscape(testTableBucketARN("lake")) + "/tables/rename"
	for _, tt := range []struct{ body, kind string }{
		{`{"source": {"namespace": ["sales"], "name": "orders"}, "destination": {"namespace": ["sales"], "name": "other"}}`, "AlreadyExistsException"},
		{`{"source": {"namespace": ["sales"], "name": "orders"}, "destination": {"namespace": ["sales"], "name": "orders"}}`, "AlreadyExistsException"},
		{`{"source": {"namespace": ["sales"], "name": "orders"}, "destination": {"namespace": ["us"], "name": "orders"}}`, "NoSuchNamespaceException"},
		{`{"source": {"namespace": ["sales"], "name": "orders"}, "destination": {"namespace": ["sales"], "name": "Orders"}}`, "BadRequestException"},
		{`{"source": {"namespace": ["sales"], "name": "orders"}, "destination": {"namespace": ["sales", "eu"], "name": "orders"}}`, "BadRequestException"},
		{`{"source": {"namespace": ["sales"], "name": "orders"}}`, "BadRequestException"},
		{`{"source": {"namespace": ["sales"], "name": "missing"}, "destination": {"namespace": ["sales"], "name": "orders2"}}`, "NoSuchTableException"},
		{`{"source": {"namespace": ["sales"], "name": "Orders"}, "destination": {"namespace": ["sales"], "name": "orders2"}}`, "NoSuchTableException"},
		{`{"source": {"namespace": ["sales", "eu"], "name": "orders"}, "destination": {"namespace": ["sales"], "name": "orders2"}}`, "NoSuchTableException"},
		{`{}`, "NoSuchTableException"},
		{`[]`, "BadRequestException"},
		{`{"source": {"namespace": ["sales"], "name": "orders"}, "destination": {"namespace": ["eu"], "name": "orders2"}}`, ""},
	} {
		resp, body := g.iceberg(t, "POST", path, tt.body)
		checkIceberg(t, tt.body, resp, body, tt.kind, nil)
	}
	table, err := g.store.GetTable(t.Context(), "lake", "eu", "orders2")
	if err != nil || table.ID != "id-of-orders" || table.NamespaceID != "id-of-eu" || table.VersionToken == "token-of-orders" {
		t.Errorf("renamed: %+v, %v", table, err)
	}
	resp, body := g.iceberg(t, "POST", "/v1/"+url.PathEscape(testTableBucketARN("missing"))+"/tables/rename", `{"source": {"namespace": ["a"], "name": "b"}, "destination": {"namespace": ["a"], "name": "c"}}`)
	checkIceberg(t, "missing table bucket", resp, body, "NoSuchWarehouseException", nil)
}
