package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// newIcebergGateway returns a gateway with the table lake/sales/orders, whose path
// is this, and with the volume that has its files.
func newIcebergGateway(t *testing.T) (g *testGateway, path string, volume *fakeVolume) {
	t.Helper()
	g = newTablesGateway(t)
	volume = g.seaweed.addVolume(t, "7", nil)
	g.s3a.volumes.chunkSize = defaultChunkSize // so that a file is one chunk
	g.createNamespace(t, "lake", "sales")
	path = "/v1/" + url.PathEscape(testTableBucketARN("lake")) + "/namespaces/sales/tables"
	resp, body := g.iceberg(t, "POST", path, `{"name": "orders", "schema": `+testSchema+`}`)
	checkIceberg(t, "create", resp, body, "", new(any))
	return g, path + "/orders", volume
}

func (g *testGateway) loadIcebergTable(t *testing.T, path string) (table icebergTable) {
	t.Helper()
	resp, body := g.iceberg(t, "GET", path, "")
	checkIceberg(t, "load", resp, body, "", &table)
	return table
}

// addSnapshot returns the updates that append to the main branch.
func addSnapshot(id, sequence int, parent string) string {
	return fmt.Sprintf(`{"action": "add-snapshot", "snapshot": {"snapshot-id": %d, %s "sequence-number": %d, "timestamp-ms": %d, "manifest-list": "s3://x/%d.avro", "summary": {"operation": "append"}, "schema-id": 0}},
		{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": %d}`, id, parent, sequence, time.Now().UnixMilli(), id, id)
}

func TestIcebergCommit(t *testing.T) {
	g, path, volume := newIcebergGateway(t)
	before := g.loadIcebergTable(t, path)
	id := before.fields(t)["table-uuid"].(string)
	const fails = "CommitFailedException"
	commits := 0
	for _, tt := range []struct{ requirements, updates, kind string }{
		{`{"type": "assert-table-uuid", "uuid": "` + id + `"}`, `{"action": "set-properties", "updates": {"a": "b", "c": "d"}}`, ""},
		{``, `{"action": "remove-properties", "removals": ["c"]}, {"action": "new", "a": 1}`, "BadRequestException"},
		{`{"type": "assert-table-uuid", "uuid": "9e1ae6bb-1a5c-4a3c-93f3-1f4a4e4c2b11"}`, `{"action": "remove-properties", "removals": ["a"]}`, fails},
		{`{"type": "assert-create"}`, `{"action": "remove-properties", "removals": ["a"]}`, fails},
		{`{"type": "assert-new"}`, `{"action": "remove-properties", "removals": ["a"]}`, "BadRequestException"},
		{`null`, `{"action": "remove-properties", "removals": ["a"]}`, "BadRequestException"},
		{``, `{"action": "set-location", "location": "s3://other"}`, "BadRequestException"},
		{``, `{"action": "assign-uuid", "uuid": "9e1ae6bb-1a5c-4a3c-93f3-1f4a4e4c2b11"}`, "BadRequestException"},
		{``, `{"action": "upgrade-format-version", "format-version": 1}`, "BadRequestException"},
		{``, `{"action": "set-current-schema", "schema-id": 7}`, "BadRequestException"},
		{``, `{"action": "remove-schemas", "schema-ids": [0]}`, "BadRequestException"}, // the current one
		{`{"type": "assert-ref-snapshot-id", "ref": "main"}`, addSnapshot(11, 1, ""), ""},
		{`{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}`, addSnapshot(12, 2, `"parent-snapshot-id": 11,`), fails},
		{`{"type": "assert-ref-snapshot-id", "ref": "main"}`, addSnapshot(12, 2, `"parent-snapshot-id": 11,`), fails},
		{`{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 11}`, addSnapshot(12, 2, `"parent-snapshot-id": 11,`), ""},
		{``, `{"action": "set-statistics", "statistics": {"snapshot-id": 12, "statistics-path": "s3://x/s.puffin", "file-size-in-bytes": 9, "file-footer-size-in-bytes": 1, "blob-metadata": []}}`, ""},
		// Something else was committed since this snapshot was made.
		{``, addSnapshot(13, 2, `"parent-snapshot-id": 11,`), fails},
		{`{"type": "assert-current-schema-id", "current-schema-id": 0}, {"type": "assert-last-assigned-field-id", "last-assigned-field-id": 2}`,
			`{"action": "add-schema", "schema": {"type": "struct", "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}, {"id": 3, "name": "note", "required": false, "type": "string"}]}, "last-column-id": 3}, {"action": "set-current-schema", "schema-id": -1}`, ""},
		{`{"type": "assert-current-schema-id", "current-schema-id": 0}`, `{"action": "set-properties", "updates": {"late": "1"}}`, fails},
	} {
		body := `{"identifier": {"namespace": ["sales"], "name": "orders"}, "requirements": [` + tt.requirements + `], "updates": [` + tt.updates + `], "new": 1}`
		var result icebergTable
		stored, _ := g.store.GetTable(t.Context(), "lake", "sales", "orders")
		resp, answer := g.iceberg(t, "POST", path, body)
		checkIceberg(t, body, resp, answer, tt.kind, &result)
		after := g.loadIcebergTable(t, path)
		if tt.kind != "" {
			if !reflect.DeepEqual(after, before) {
				t.Errorf("%s changed the table to %s", body, after)
			}
			continue
		}
		commits++
		if !reflect.DeepEqual(after, result) || !strings.Contains(result.Location, fmt.Sprintf("--table-s3/metadata/%05d-", commits)) {
			t.Errorf("%s: %s, but the table is %s", body, result, after)
		}
		if table, _ := g.store.GetTable(t.Context(), "lake", "sales", "orders"); table.VersionToken == stored.VersionToken || !table.Modified.After(stored.Modified) {
			t.Errorf("the version did not change: %+v", table)
		}
		if log, _ := result.fields(t)["metadata-log"].([]any); len(log) != commits || log[commits-1].(map[string]any)["metadata-file"] != before.Location {
			t.Errorf("%s: metadata log %v", body, log)
		}
		before = after
	}
	fields := before.fields(t)
	if commits != 5 || len(fields["statistics"].([]any)) != 1 || !reflect.DeepEqual(fields["properties"], map[string]any{"a": "b", "c": "d"}) || fields["current-snapshot-id"] != 12.0 || len(fields["snapshots"].([]any)) != 2 || fields["last-column-id"] != 3.0 || fields["current-schema-id"] != 1.0 {
		t.Errorf("after %d commits: %s", commits, before.Metadata)
	}
	if left := g.filesLeft(t, volume); left != 1+commits {
		t.Errorf("%d files", left)
	}

	for _, body := range []string{
		`{}`,
		`{"requirements": null, "updates": null}`,
		`{"requirements": [{"type": "assert-table-uuid", "uuid": "` + id + `"}], "updates": []}`,
		`{"requirements": [], "updates": [{"action": "assign-uuid", "uuid": "` + id + `"}]}`,
	} {
		var result icebergTable
		resp, answer := g.iceberg(t, "POST", path, body)
		checkIceberg(t, body, resp, answer, "", &result)
		if !reflect.DeepEqual(result, before) {
			t.Errorf("%s changed the table to %s", body, result)
		}
	}
	for _, body := range []string{``, `[]`, `{"updates": {}}`, `{"updates": [{"a": 1}]}`} {
		resp, answer := g.iceberg(t, "POST", path, body)
		checkIceberg(t, body, resp, answer, "BadRequestException", nil)
	}
}

func TestIcebergCommitMissingTable(t *testing.T) {
	g, path, _ := newIcebergGateway(t)
	g.createTable(t, "lake", "sales", "empty") // without a metadata file
	for path, kind := range map[string]string{
		strings.Replace(path, "/orders", "/other", 1): "NoSuchTableException",
		strings.Replace(path, "/orders", "/empty", 1): "NoSuchTableException",
		strings.Replace(path, "/sales", "/eu", 1):     "NoSuchTableException",
		strings.Replace(path, "lake", "missing", 1):   "NoSuchWarehouseException",
	} {
		resp, body := g.iceberg(t, "POST", path, `{"requirements": [], "updates": []}`)
		checkIceberg(t, path, resp, body, kind, nil)
	}
}

// Clients can also write metadata files on their own.
func TestIcebergCommitAfterClient(t *testing.T) {
	g, path, _ := newIcebergGateway(t)
	table, err := g.store.GetTable(t.Context(), "lake", "sales", "orders")
	if err != nil {
		t.Fatal(err)
	}
	created := string(g.loadIcebergTable(t, path).Metadata)
	for _, tt := range []struct{ key, data, next, kind string }{
		{"metadata/00041-a.metadata.json", created, "/metadata/00042-", ""},
		{"v7.metadata.json", created, "/metadata/00000-", ""},
		{"-1-a.metadata.json", created, "/metadata/00000-", ""},
		{"a.metadata.json", strings.Replace(created, "{", `{"new-field": 1,`, 1), "", "BadRequestException"},
		{"b.metadata.json", `{"format-version": 9}`, "", "BadRequestException"},
		{"c.metadata.json", `[]`, "", "BadRequestException"},
		{"d.metadata.json", `{}`, "", "BadRequestException"},
	} {
		if resp, body := g.send(t, "PUT", "/"+table.Bucket+"/"+tt.key, tt.data); resp.StatusCode != http.StatusOK {
			t.Fatal(body)
		}
		location := table.warehouseLocation() + "/" + tt.key
		if err := g.store.UpdateTable(t.Context(), "lake", "sales", "orders", func(table *TableMetadata) error { table.MetadataLocation = location; return nil }); err != nil {
			t.Fatal(err)
		}
		var result icebergTable
		resp, body := g.iceberg(t, "POST", path, `{"updates": [{"action": "set-properties", "updates": {"a": "b"}}]}`)
		checkIceberg(t, tt.key, resp, body, tt.kind, &result)
		if !strings.Contains(result.Location, tt.next) {
			t.Errorf("%s: the next file is %s", tt.key, result.Location)
		}
		if after, _ := g.store.GetTable(t.Context(), "lake", "sales", "orders"); tt.kind != "" && after.MetadataLocation != location {
			t.Errorf("%s: the location is now %s", tt.key, after.MetadataLocation)
		}
	}
}

// No field of a metadata file is lost by a commit.
func TestIcebergCommitKeepsFields(t *testing.T) {
	const common = `"table-uuid": "9e1ae6bb-1a5c-4a3c-93f3-1f4a4e4c2b11", "location": "s3://a--table-s3", "last-updated-ms": 1767323045000, "last-column-id": 2,
		"schemas": [` + testSchema + `], "current-schema-id": 0,
		"partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0, "last-partition-id": 999,
		"sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0, "properties": {"a": "b"},
		"current-snapshot-id": 11, "refs": {"main": {"snapshot-id": 11, "type": "branch"}},
		"snapshot-log": [{"snapshot-id": 11, "timestamp-ms": 1767323045000}], "metadata-log": [{"metadata-file": "s3://a--table-s3/0.metadata.json", "timestamp-ms": 1767323040000}],
		"statistics": [{"snapshot-id": 11, "statistics-path": "s3://a--table-s3/s.puffin", "file-size-in-bytes": 1, "file-footer-size-in-bytes": 1, "blob-metadata": []}],
		"partition-statistics": [{"snapshot-id": 11, "statistics-path": "s3://a--table-s3/p.parquet", "file-size-in-bytes": 1}],`
	seen := map[string]bool{}
	for name, metadata := range map[string]string{
		"version 1": `{"format-version": 1, ` + common + `"schema": ` + testSchema + `, "partition-spec": [],
			"snapshots": [{"snapshot-id": 11, "sequence-number": 0, "timestamp-ms": 1767323045000, "manifest-list": "s3://a--table-s3/1.avro", "summary": {"operation": "append"}, "schema-id": 0}]}`,
		"version 3": `{"format-version": 3, ` + common + `"last-sequence-number": 1, "next-row-id": 5, "encryption-keys": [{"key-id": "k", "encrypted-key-metadata": "YQ=="}],
			"snapshots": [{"snapshot-id": 11, "sequence-number": 1, "timestamp-ms": 1767323045000, "manifest-list": "s3://a--table-s3/1.avro", "summary": {"operation": "append"}, "schema-id": 0, "first-row-id": 0, "added-rows": 5, "key-id": "k"}]}`,
	} {
		base, err := parseMetadata(json.RawMessage(metadata))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		r := &s3Request{body: []byte(`{"updates": [{"action": "set-properties", "updates": {"c": "d"}}]}`)}
		commit, err := r.parseIcebergCommit()
		if err != nil {
			t.Fatal(err)
		}
		changed, err := commit.apply(base, "s3://a--table-s3/1.metadata.json")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		data, err := marshalMetadata(changed)
		if err != nil {
			t.Fatal(err)
		}
		var before, after map[string]any
		if err := errors.Join(json.Unmarshal([]byte(metadata), &before), json.Unmarshal(data, &after)); err != nil {
			t.Fatal(err)
		}
		for field, value := range before {
			seen[field] = true
			switch field {
			case "last-updated-ms", "metadata-log", "properties": // these change
				continue
			case "schema", "schemas": // these get the default of a field
				if after[field] != nil {
					continue
				}
			}
			if !reflect.DeepEqual(after[field], value) {
				t.Errorf("%s: %s was %v and is %v", name, field, value, after[field])
			}
		}
		for field, value := range after {
			if before[field] == nil {
				t.Errorf("%s: %s is new: %v", name, field, value)
			}
		}
	}
	for _, field := range knownMetadataFields {
		if !seen[field] {
			t.Errorf("%s is not tested", field)
		}
	}
}

// Commits that do not exclude each other all succeed, whoever is first.
func TestIcebergConcurrentCommits(t *testing.T) {
	g, path, volume := newIcebergGateway(t)
	var wg sync.WaitGroup
	const writers = 8
	for i := range writers {
		wg.Go(func() {
			resp, body := g.iceberg(t, "POST", path, fmt.Sprintf(`{"requirements": [], "updates": [{"action": "set-properties", "updates": {"p%d": "v"}}]}`, i))
			checkIceberg(t, "commit", resp, body, "", new(any))
		})
	}
	// Of those that do, one succeeds.
	var mu sync.Mutex
	statuses := map[int]int{}
	for i := range writers {
		wg.Go(func() {
			resp, _ := g.iceberg(t, "POST", path, `{"requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}], "updates": [`+addSnapshot(i+1, 1, "")+`]}`)
			mu.Lock()
			defer mu.Unlock()
			statuses[resp.StatusCode]++
		})
	}
	wg.Wait()
	fields := g.loadIcebergTable(t, path).fields(t)
	if len(fields["properties"].(map[string]any)) != writers || len(fields["snapshots"].([]any)) != 1 || statuses[200] != 1 || statuses[409] != writers-1 {
		t.Errorf("statuses %v, metadata %v", statuses, fields)
	}
	if left := g.filesLeft(t, volume); left != 1+writers+1 {
		t.Errorf("%d files", left)
	}
}

// commitStore does something else than to update a table.
type commitStore struct {
	*memoryStore
	update func(update func() error) error
}

func (s commitStore) UpdateTable(ctx context.Context, bucket, namespace, name string, update func(*TableMetadata) error) error {
	return s.update(func() error { return s.memoryStore.UpdateTable(ctx, bucket, namespace, name, update) })
}

func TestIcebergCommitErrors(t *testing.T) {
	broken := errors.New("broken")
	for name, tt := range map[string]struct {
		update func(update func() error) error
		status int
		kind   string
		files  int
	}{
		"it is written, but the store does not say so": {func(update func() error) error { return errors.Join(update(), broken) }, 500, "CommitStateUnknownException", 2},
		"it is not written, and the store fails":       {func(func() error) error { return broken }, 500, "CommitStateUnknownException", 2},
		"there is always a newer version":              {func(func() error) error { return errVersionToken }, 409, "CommitFailedException", 1},
		"the table is deleted":                         {func(func() error) error { return ErrNoSuchTable }, 404, "NoSuchTableException", 1},
		"the namespace is deleted":                     {func(func() error) error { return ErrNoSuchNamespace }, 404, "NoSuchTableException", 1},
	} {
		g, path, volume := newIcebergGateway(t)
		attempts := 0
		g.s3a.metadata = commitStore{g.store, func(update func() error) error { attempts++; return tt.update(update) }}
		resp, body := g.iceberg(t, "POST", path, `{"updates": [{"action": "set-properties", "updates": {"a": "b"}}]}`)
		if resp.StatusCode != tt.status || !strings.Contains(body, `"type":"`+tt.kind+`"`) {
			t.Errorf("%s: status %d, %s", name, resp.StatusCode, body)
		}
		if want := map[bool]int{true: maxCommitAttempts, false: 1}[tt.status == 409]; attempts != want {
			t.Errorf("%s: %d attempts", name, attempts)
		}
		// What the table may have is kept.
		if left := g.filesLeft(t, volume); left != tt.files {
			t.Errorf("%s: %d files", name, left)
		}
	}
}

// A commit with the API of S3 Tables in between is not lost.
func TestIcebergCommitAfterOther(t *testing.T) {
	g, path, _ := newIcebergGateway(t)
	first := true
	g.s3a.metadata = commitStore{g.store, func(update func() error) error {
		if first {
			first = false
			if resp, body := g.iceberg(t, "POST", path, `{"updates": [{"action": "set-properties", "updates": {"other": "1"}}]}`); resp.StatusCode != http.StatusOK {
				t.Error(body)
			}
		}
		return update()
	}}
	var result icebergTable
	resp, body := g.iceberg(t, "POST", path, `{"updates": [{"action": "set-properties", "updates": {"a": "b"}}]}`)
	checkIceberg(t, "commit", resp, body, "", &result)
	if fields := result.fields(t); !reflect.DeepEqual(fields["properties"], map[string]any{"a": "b", "other": "1"}) || !strings.Contains(result.Location, "/00002-") {
		t.Errorf("%s, %v", result.Location, fields)
	}
}
