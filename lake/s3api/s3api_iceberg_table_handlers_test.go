package s3api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	icebergtable "github.com/apache/iceberg-go/table"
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
	for _, query := range []string{"", "?purgeRequested=false", "?purgeRequested=yes"} {
		resp, body := g.iceberg(t, "DELETE", path+"orders"+query, "")
		checkIceberg(t, "drop with "+query, resp, body, "BadRequestException", nil)
	}
	if _, err := g.store.GetBucket(t.Context(), table.Bucket); err != nil {
		t.Error(err)
	}
	// Python writes True.
	resp, body := g.iceberg(t, "DELETE", path+"orders?purgeRequested=True", "")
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

const testSchema = `{"type": "struct", "schema-id": 0, "fields": [
	{"id": 0, "name": "id", "required": true, "type": "long"},
	{"id": 1, "name": "day", "required": false, "type": "date"}]}`

// icebergTable is the answer to a request that creates, loads or changes a table.
type icebergTable struct {
	Location string          `json:"metadata-location"`
	Metadata json.RawMessage `json:"metadata"`
}

func (table icebergTable) fields(t *testing.T) (fields map[string]any) {
	t.Helper()
	if err := json.Unmarshal(table.Metadata, &fields); err != nil {
		t.Error(err)
	}
	return fields
}

func TestIcebergCreateTable(t *testing.T) {
	g := newTablesGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	g.s3a.volumes.chunkSize = defaultChunkSize // so that a file is one chunk
	g.createNamespace(t, "lake", "sales")
	arn := url.PathEscape(testTableBucketARN("lake"))
	path := "/v1/" + arn + "/namespaces/sales/tables"
	for _, tt := range []struct{ path, body, kind string }{
		{path, `{"name": "orders", "schema": ` + testSchema + `}`, ""},
		{path, `{"name": "orders", "schema": ` + testSchema + `}`, "AlreadyExistsException"},
		// As from clients in Java, with columns that are numbered from 0.
		{path, `{"name": "by_day", "location": null, "schema": ` + testSchema + `, "partition-spec": {"spec-id": 0, "fields": [{"name": "day", "transform": "identity", "source-id": 1, "field-id": 1000}]}, "write-order": {"order-id": 1, "fields": [{"transform": "identity", "source-id": 0, "direction": "asc", "null-order": "nulls-first"}]}, "properties": {"a": "b", "format-version": "3"}, "stage-create": false}`, ""},
		{path, `{"name": "v1", "schema": ` + testSchema + `, "partition-spec": null, "write-order": null, "properties": {"format-version": "1"}, "new": 1}`, ""},
		{path, `{"name": "other", "schema": ` + testSchema + `, "stage-create": true}`, "BadRequestException"},
		{path, `{"name": "other", "schema": ` + testSchema + `, "location": "s3://bkt/other"}`, "BadRequestException"},
		{path, `{"name": "other", "schema": ` + testSchema + `, "properties": {"format-version": "9"}}`, "BadRequestException"},
		{path, `{"name": "other", "schema": ` + testSchema + `, "partition-spec": {"fields": [{"name": "x", "transform": "identity", "source-id": 7}]}}`, "BadRequestException"},
		{path, `{"name": "other", "schema": {"type": "struct", "fields": [{"id": 1, "name": "a", "type": "nonsense", "required": true}]}}`, "BadRequestException"},
		{path, `{"name": "other"}`, "BadRequestException"},
		{path, `{"schema": ` + testSchema + `}`, "BadRequestException"},
		{path, `{"name": "Other", "schema": ` + testSchema + `}`, "BadRequestException"},
		{path, ``, "BadRequestException"},
		{"/v1/" + arn + "/namespaces/eu/tables", `{"name": "other", "schema": ` + testSchema + `}`, "NoSuchNamespaceException"},
		{"/v1/" + arn + "/namespaces/Eu/tables", `{"name": "other", "schema": ` + testSchema + `}`, "NoSuchNamespaceException"},
		{"/v1/" + url.PathEscape(testTableBucketARN("missing")) + "/namespaces/sales/tables", `{"name": "other", "schema": ` + testSchema + `}`, "NoSuchWarehouseException"},
	} {
		var created, loaded icebergTable
		resp, body := g.iceberg(t, "POST", tt.path, tt.body)
		checkIceberg(t, tt.body, resp, body, tt.kind, &created)
		if tt.kind != "" {
			continue
		}
		var request struct{ Name string }
		json.Unmarshal([]byte(tt.body), &request)
		resp, body = g.iceberg(t, "HEAD", path+"/"+request.Name, "")
		checkIceberg(t, request.Name+" exists", resp, body, "", nil)
		resp, body = g.iceberg(t, "GET", path+"/"+request.Name+"?snapshots=all", "")
		checkIceberg(t, "load "+request.Name, resp, body, "", &loaded)
		if !reflect.DeepEqual(created, loaded) {
			t.Errorf("%s: created %s, but loaded %s", request.Name, created, loaded)
		}

		// S3 Tables has the same table, and S3 the same file.
		table, err := g.store.GetTable(t.Context(), "lake", "sales", request.Name)
		if err != nil || table.MetadataLocation != created.Location || !strings.HasPrefix(created.Location, table.warehouseLocation()+"/metadata/00000-") {
			t.Fatalf("%s: table %+v, %v, but the location is %s", request.Name, table, err, created.Location)
		}
		resp, body = g.do(t, "GET", "/"+table.Bucket+"/"+table.MetadataKey())
		if resp.StatusCode != http.StatusOK || body != string(created.Metadata) || resp.Header.Get("Content-Type") != "application/json" {
			t.Errorf("%s: the file is %s, %v", request.Name, body, resp.Header)
		}

		if _, err := icebergtable.ParseMetadataBytes(created.Metadata); err != nil {
			t.Error(err)
		}
		fields := created.fields(t)
		version := map[string]float64{"orders": 2, "by_day": 3, "v1": 1}[request.Name]
		if fields["format-version"] != version || fields["location"] != table.warehouseLocation() || fields["last-column-id"] != 2.0 {
			t.Errorf("%s: metadata %s", request.Name, created.Metadata)
		}
		properties := map[string]any{}
		if request.Name == "by_day" {
			properties["a"] = "b"
			if text := string(created.Metadata); !strings.Contains(text, `"source-id":2,"field-id":1000,"name":"day"`) || !strings.Contains(text, `"source-id":1,"transform":"identity","direction":"asc"`) {
				t.Errorf("partitions and order: %s", created.Metadata)
			}
		}
		noSnapshot := any(-1.0)
		if version == 3 {
			noSnapshot = nil // as the specification has it
		}
		for name, want := range map[string]any{"current-snapshot-id": noSnapshot, "snapshots": []any{}, "snapshot-log": []any{}, "metadata-log": []any{}, "refs": map[string]any{}, "properties": properties} {
			if got, ok := fields[name]; !ok || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s is %v, want %v", request.Name, name, got, want)
			}
		}
	}
	if left := g.filesLeft(t, volume); len(g.store.tables) != 3 || left != 3 {
		t.Errorf("%d tables, %d files", len(g.store.tables), left)
	}
}

func TestIcebergCreateTableFails(t *testing.T) {
	g := newTablesGateway(t)
	g.createNamespace(t, "lake", "sales")
	path := "/v1/" + url.PathEscape(testTableBucketARN("lake")) + "/namespaces/sales/tables"
	resp, body := g.iceberg(t, "POST", path, `{"name": "orders", "schema": `+testSchema+`}`) // there is no volume to write to
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, "ServiceUnavailableException") {
		t.Errorf("status %d, %s", resp.StatusCode, body)
	}
	if len(g.store.tables) != 0 {
		t.Errorf("tables: %v", g.store.tables)
	}
}

func TestIcebergLoadTable(t *testing.T) {
	g := newTablesGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	g.s3a.volumes.chunkSize = 1 << 10
	g.createNamespace(t, "lake", "sales")
	arn := url.PathEscape(testTableBucketARN("lake"))
	path := "/v1/" + arn + "/namespaces/sales/tables/"
	table := g.createTable(t, "lake", "sales", "orders")
	set := func(location string) {
		t.Helper()
		if err := g.store.UpdateTable(t.Context(), "lake", "sales", "orders", func(table *TableMetadata) error { table.MetadataLocation = location; return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for _, method := range []string{"GET", "HEAD"} {
		for path, kind := range map[string]string{
			path + "orders": "NoSuchTableException", // it has no metadata yet
			path + "other":  "NoSuchTableException",
			path + "Orders": "NoSuchTableException",
			"/v1/" + arn + "/namespaces/eu/tables/orders":                                              "NoSuchTableException",
			"/v1/" + url.PathEscape(testTableBucketARN("missing")) + "/namespaces/sales/tables/orders": "NoSuchWarehouseException",
		} {
			resp, body := g.iceberg(t, method, path, "")
			checkIceberg(t, method+" "+path, resp, body, kind, nil)
		}
	}

	zip := func(data string) string {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		w.Write([]byte(data))
		w.Close()
		return b.String()
	}
	const metadata = `{"format-version": 2, "new-field": 9007199254740993, "text": "` // a number that does not fit in a float64
	long := metadata + strings.Repeat("a", 3<<10) + `"}`
	for _, tt := range []struct{ name, key, data, kind string }{
		{"plain", "a.metadata.json", metadata + `"}`, ""},
		{"in several chunks", "metadata/b.metadata.json", long, ""},
		{"compressed", "metadata/c.gz.metadata.json", zip(metadata + `"}`), ""},
		{"compressed, old name", "metadata/d.metadata.json.gz", zip(metadata + `"}`), ""},
		{"empty", "e.metadata.json", "", "BadRequestException"},
		{"not JSON", "f.metadata.json", "PAR1", "BadRequestException"},
		{"cut off", "g.metadata.json", metadata, "BadRequestException"},
		{"compressed, cut off", "h.metadata.json", zip(long)[:40], "BadRequestException"},
		{"compressed, not JSON", "i.metadata.json", zip("a"), "BadRequestException"},
		{"compressed, too large", "j.metadata.json", zip(`{"a": "` + strings.Repeat("a", maxMetadataFile) + `"}`), "BadRequestException"},
	} {
		if resp, body := g.send(t, "PUT", "/"+table.Bucket+"/"+tt.key, tt.data); resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s: %s", tt.key, body)
		}
		set(table.warehouseLocation() + "/" + tt.key)
		var loaded struct {
			icebergTable
			Config map[string]string
		}
		resp, body := g.iceberg(t, "GET", path+"orders", "")
		checkIceberg(t, tt.name, resp, body, tt.kind, &loaded)
		if tt.kind != "" {
			continue
		}
		if !strings.Contains(string(loaded.Metadata), `"new-field":9007199254740993`) || loaded.Location != table.warehouseLocation()+"/"+tt.key || loaded.Config == nil {
			t.Errorf("%s: %s", tt.name, body)
		}
		if tt.data == long && !strings.Contains(body, strings.Repeat("a", 3<<10)) {
			t.Errorf("%s: %s", tt.name, body)
		}
	}

	set(table.warehouseLocation() + "/missing.metadata.json")
	resp, body := g.iceberg(t, "GET", path+"orders", "")
	checkIceberg(t, "missing file", resp, body, "BadRequestException", nil)
	if err := g.store.PutObject(t.Context(), table.Bucket, "large.metadata.json", &ObjectMetadata{Size: maxMetadataFile + 1}, nil); err != nil {
		t.Fatal(err)
	}
	set(table.warehouseLocation() + "/large.metadata.json")
	resp, body = g.iceberg(t, "GET", path+"orders", "")
	checkIceberg(t, "too large", resp, body, "BadRequestException", nil)

	set(table.warehouseLocation() + "/a.metadata.json")
	g.seaweed.move("7", "127.0.0.1:1")
	g.s3a.volumes = newTestVolumeClient(g.seaweed.master)
	resp, body = g.iceberg(t, "GET", path+"orders", "")
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, "ServiceUnavailableException") {
		t.Errorf("without the volume: status %d, %s", resp.StatusCode, body)
	}
}
