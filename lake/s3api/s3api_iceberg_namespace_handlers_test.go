package s3api

import (
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestIcebergCreateNamespace(t *testing.T) {
	g := newTablesGateway(t)
	arn := g.createTableBucket(t, "lake")
	missing := url.PathEscape(testTableBucketARN("missing"))
	for _, tt := range []struct{ arn, body, kind string }{
		{arn, `{"namespace": ["sales"], "properties": {"owner": "alice"}}`, ""},
		{arn, `{"namespace": ["sales"]}`, "AlreadyExistsException"},
		{arn, `{"namespace": ["other"], "new-in-the-specification": 1}`, ""},
		{missing, `{"namespace": ["third"]}`, "NoSuchWarehouseException"},
		{"lake", `{"namespace": ["third"]}`, "BadRequestException"},
		{arn, ``, "BadRequestException"},
		{arn, `{"namespace": "third"}`, "BadRequestException"},
		{arn, `{"namespace": []}`, "BadRequestException"},
		{arn, `{"namespace": ["third", "eu"]}`, "BadRequestException"},
		{arn, `{"namespace": ["Third"]}`, "BadRequestException"},
		{arn, `{"namespace": ["aws_third"]}`, "BadRequestException"},
		{arn, `{"namespace": ["third"], "properties": {"location": "s3://bkt"}}`, "BadRequestException"},
		{arn, `{"namespace": ["third"], "properties": {"owner": "` + strings.Repeat("a", 256) + `"}}`, "BadRequestException"},
	} {
		var got icebergNamespaceDescription
		resp, body := g.iceberg(t, "POST", "/v1/"+tt.arn+"/namespaces", tt.body)
		checkIceberg(t, tt.body, resp, body, tt.kind, &got)
		if tt.kind != "" {
			continue
		}
		stored := g.store.namespaces["lake"][got.Namespace[0]]
		if stored == nil || len(stored.ID) != 36 || time.Since(stored.Created) > time.Minute || got.Properties == nil || got.Properties["owner"] != stored.Owner || (stored.Owner != "") != strings.Contains(tt.body, "alice") {
			t.Errorf("%s: %s, stored %+v", tt.body, body, stored)
		}
	}
	if len(g.store.namespaces["lake"]) != 2 {
		t.Errorf("namespaces: %v", g.store.namespaces)
	}
}

func TestIcebergNamespace(t *testing.T) {
	g := newTablesGateway(t)
	path := "/v1/" + g.createTableBucket(t, "lake") + "/namespaces/"
	if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: "sales", ID: "a-b", Created: testModified, Owner: "alice"}); err != nil {
		t.Fatal(err)
	}
	var got icebergNamespaceDescription
	resp, body := g.iceberg(t, "GET", path+"sales", "")
	checkIceberg(t, "get", resp, body, "", &got)
	if want := (icebergNamespaceDescription{[1]string{"sales"}, map[string]string{"owner": "alice"}}); !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	resp, body = g.iceberg(t, "HEAD", path+"sales", "")
	checkIceberg(t, "exists", resp, body, "", nil)

	g.createTable(t, "lake", "sales", "orders")
	resp, body = g.iceberg(t, "DELETE", path+"sales", "")
	checkIceberg(t, "drop with a table", resp, body, "NamespaceNotEmptyException", nil)
	if err := g.store.DeleteTable(t.Context(), "lake", "sales", "orders", nil); err != nil {
		t.Fatal(err)
	}
	resp, body = g.iceberg(t, "DELETE", path+"sales", "")
	checkIceberg(t, "drop", resp, body, "", nil)

	missing := "/v1/" + url.PathEscape(testTableBucketARN("missing")) + "/namespaces/"
	for _, method := range []string{"GET", "HEAD", "DELETE"} {
		for path, kind := range map[string]string{
			path + "sales":       "NoSuchNamespaceException",
			path + "Sales":       "NoSuchNamespaceException", // engines look for names before they use them
			path + "sales%1Feu":  "NoSuchNamespaceException", // two levels
			missing + "sales":    "NoSuchWarehouseException",
			"/v1/a/namespaces/b": "BadRequestException",
		} {
			resp, body = g.iceberg(t, method, path, "")
			checkIceberg(t, method+" "+path, resp, body, kind, nil)
		}
	}
}

func TestIcebergListNamespaces(t *testing.T) {
	g := newTablesGateway(t)
	path := "/v1/" + g.createTableBucket(t, "lake") + "/namespaces"
	type page struct {
		Token      string     `json:"next-page-token"`
		Namespaces [][]string `json:"namespaces"`
	}
	list := func(query, kind string) (got page) {
		t.Helper()
		resp, body := g.iceberg(t, "GET", path+query, "")
		checkIceberg(t, query, resp, body, kind, &got)
		return got
	}
	if got := list("", ""); got.Namespaces == nil || len(got.Namespaces) != 0 {
		t.Errorf("none: %+v", got)
	}
	for _, name := range []string{"a", "b", "c"} {
		if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	for _, query := range []string{"", "?pageToken=", "?pageSize=1", "?parent="} {
		if got := list(query, ""); !reflect.DeepEqual(got, page{"", [][]string{{"a"}, {"b"}, {"c"}}}) {
			t.Errorf("%q: %+v", query, got)
		}
	}
	first := list("?pageToken=&pageSize=2", "")
	if last := list("?pageSize=2&pageToken="+first.Token, ""); !reflect.DeepEqual(first.Namespaces, [][]string{{"a"}, {"b"}}) || !reflect.DeepEqual(last, page{"", [][]string{{"c"}}}) {
		t.Errorf("two pages: %+v, %+v", first, last)
	}
	if got := list("?parent=a", ""); got.Namespaces == nil || len(got.Namespaces) != 0 {
		t.Errorf("in a namespace: %+v", got)
	}
	list("?parent=d", "NoSuchNamespaceException")
	list("?parent=a%1Fb", "NoSuchNamespaceException")
	list("?pageSize=0", "BadRequestException")
}
