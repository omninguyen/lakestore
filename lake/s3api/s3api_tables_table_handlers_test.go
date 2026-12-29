package s3api

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/s3tables"
	"github.com/aws/aws-sdk-go-v2/service/s3tables/types"
)

// createNamespace adds a table bucket with a namespace to the store and returns
// the path to them.
func (g *testGateway) createNamespace(t *testing.T, bucket, namespace string) string {
	t.Helper()
	arn := g.createTableBucket(t, bucket)
	if err := g.store.CreateNamespace(t.Context(), bucket, &NamespaceMetadata{Name: namespace, ID: "id-of-" + namespace, Created: testModified}); err != nil {
		t.Fatal(err)
	}
	return arn + "/" + namespace
}

// createTable adds a table to the namespace that createNamespace made.
func (g *testGateway) createTable(t *testing.T, bucket, namespace, name string) *TableMetadata {
	t.Helper()
	table := &TableMetadata{
		Namespace:    namespace,
		Name:         name,
		ID:           "id-of-" + name,
		Created:      testModified,
		Modified:     testModified.Add(time.Hour),
		VersionToken: "token-of-" + name,
		Bucket:       strings.ReplaceAll(name, "_", "-") + tableStorageSuffix,
	}
	if err := g.store.CreateTable(t.Context(), bucket, table); err != nil {
		t.Fatal(err)
	}
	return table
}

func TestCreateTable(t *testing.T) {
	g := newTablesGateway(t)
	path := g.createNamespace(t, "lake", "sales")
	arn := url.PathEscape(testTableBucketARN("lake"))
	for _, tt := range []struct{ path, body, code string }{
		{path, `{"name": "orders", "format": "ICEBERG"}`, ""},
		{path, `{"name": "orders", "format": "ICEBERG"}`, "ConflictException"},
		{path, `{"name": "orders2", "format": "ICEBERG", "metadata": null, "tags": {}, "storageClassConfiguration": {"storageClass": "STANDARD"}}`, ""},
		{path, `{"name": "orders3"}`, "BadRequestException"},
		{path, `{"name": "orders3", "format": "iceberg"}`, "BadRequestException"},
		{path, `{"format": "ICEBERG"}`, "BadRequestException"},
		{path, `{"name": "Orders3", "format": "ICEBERG"}`, "BadRequestException"},
		{path, `{"name": "a/b", "format": "ICEBERG"}`, "BadRequestException"},
		{path, `{"name": "orders3", "format": "ICEBERG", "tags": {"a": "b"}}`, "BadRequestException"},
		{path, `{"name": "orders3", "format": "ICEBERG", "encryptionConfiguration": {"sseAlgorithm": "aws:kms"}}`, "BadRequestException"},
		{path, `{"name": "orders3", "format": "ICEBERG", "storageClassConfiguration": {"storageClass": "INTELLIGENT_TIERING"}}`, "BadRequestException"},
		{path, `{"name": "orders3", "format": "ICEBERG", "metadata": {"iceberg": {"schema": {"fields": []}}}}`, "BadRequestException"},
		{path, `{"name": "orders3", "format": "ICEBERG", "location": "s3://a"}`, "BadRequestException"},
		{arn + "/missing", `{"name": "orders3", "format": "ICEBERG"}`, "NotFoundException"},
		{arn + "/Sales", `{"name": "orders3", "format": "ICEBERG"}`, "BadRequestException"},
		{url.PathEscape(testTableBucketARN("missing")) + "/sales", `{"name": "orders3", "format": "ICEBERG"}`, "NotFoundException"},
		{"lake/sales", `{"name": "orders3", "format": "ICEBERG"}`, "BadRequestException"},
	} {
		var result struct{ TableARN, VersionToken string }
		resp, body := g.tables(t, "PUT", "/tables/"+tt.path, tt.body)
		checkTables(t, tt.path+" "+tt.body, resp, body, tt.code, &result)
		if tt.code != "" {
			continue
		}
		_, id, _ := strings.Cut(result.TableARN, testTableBucketARN("lake")+"/table/")
		table, err := g.store.GetTableByID(t.Context(), "lake", id)
		if err != nil || table.VersionToken != result.VersionToken || len(result.VersionToken) < 16 {
			t.Errorf("%s: %s, but the table is %+v, %v", tt.body, body, table, err)
			continue
		}
		if !regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(id) || strings.Contains(table.Bucket, id) || !validBucketName(table.Bucket) || !table.Created.Equal(table.Modified) || time.Since(table.Created) > time.Minute {
			t.Errorf("%s: table %+v", tt.body, table)
		}
	}
	if len(g.store.tables) != 2 {
		t.Errorf("tables: %v", g.store.tables)
	}
}

func TestGetTable(t *testing.T) {
	g := newTablesGateway(t)
	g.createNamespace(t, "lake", "sales")
	g.createTable(t, "lake", "sales", "orders")
	arn := testTableBucketARN("lake")
	query := func(pairs ...string) string {
		values := url.Values{}
		for i := 0; i < len(pairs); i += 2 {
			values.Set(pairs[i], pairs[i+1])
		}
		return "/get-table?" + values.Encode()
	}
	want := `{"createdAt":"2026-01-02T03:04:05.000Z","modifiedAt":"2026-01-02T04:04:05.000Z","name":"orders","namespace":["sales"],"namespaceId":"id-of-sales",` +
		`"tableARN":"` + arn + `/table/id-of-orders","tableBucketId":"id-of-lake","type":"customer","createdBy":"123456789012","format":"ICEBERG",` +
		`"modifiedBy":"123456789012","ownerAccountId":"123456789012","versionToken":"token-of-orders","warehouseLocation":"s3://orders--table-s3"}`
	for _, tt := range []struct{ uri, code string }{
		{query("tableBucketARN", arn, "namespace", "sales", "name", "orders"), ""},
		{query("tableArn", arn+"/table/id-of-orders"), ""},
		{query("tableArn", arn+"/table/id-of-orders", "tableBucketARN", arn), ""},
		{query("tableArn", arn+"/table/id-of-orders", "tableBucketARN", arn, "namespace", "sales", "name", "orders"), "BadRequestException"},
		{query("tableBucketARN", arn, "namespace", "sales"), "BadRequestException"},
		{query("tableBucketARN", arn, "name", "orders"), "BadRequestException"},
		{query("namespace", "sales", "name", "orders"), "BadRequestException"},
		{query(), "BadRequestException"},
		{query("tableBucketARN", arn, "namespace", "sales", "name", "Orders"), "BadRequestException"},
		{query("tableBucketARN", arn, "namespace", "sales/a", "name", "orders"), "BadRequestException"},
		{query("tableBucketARN", "lake", "namespace", "sales", "name", "orders"), "BadRequestException"},
		{query("tableBucketARN", arn, "namespace", "sales", "name", "orders2"), "NotFoundException"},
		{query("tableBucketARN", arn, "namespace", "sales2", "name", "orders"), "NotFoundException"},
		{query("tableBucketARN", arn+"2", "namespace", "sales", "name", "orders"), "NotFoundException"},
		{query("tableArn", arn), "BadRequestException"},
		{query("tableArn", arn+"/table/"), "BadRequestException"},
		{query("tableArn", arn+"/table/a/b"), "BadRequestException"},
		{query("tableArn", "lake/table/id-of-orders"), "BadRequestException"},
		{query("tableArn", arn+"/table/id-of-orders2"), "NotFoundException"},
		{query("tableArn", arn+"2/table/id-of-orders"), "NotFoundException"},
	} {
		resp, body := g.tables(t, "GET", tt.uri, "")
		checkTables(t, tt.uri, resp, body, tt.code, &struct{ Name string }{})
		if tt.code == "" && body != want {
			t.Errorf("%s:\n got %s\nwant %s", tt.uri, body, want)
		}
	}
}

func TestListTables(t *testing.T) {
	g := newTablesGateway(t)
	g.createNamespace(t, "lake", "sales")
	arn := url.PathEscape(testTableBucketARN("lake"))
	if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: "eu", ID: "id-of-eu"}); err != nil {
		t.Fatal(err)
	}
	list := func(arn, query, code string) (names []string, token string) {
		t.Helper()
		var page struct {
			ContinuationToken string
			Tables            []tableSummary
		}
		resp, body := g.tables(t, "GET", "/tables/"+arn+"?"+query, "")
		checkTables(t, query, resp, body, code, &page)
		if code == "" && page.Tables == nil {
			t.Errorf("%s: no list in %s", query, body)
		}
		for _, table := range page.Tables {
			names = append(names, table.Namespace[0]+"."+table.Name)
			if want := g.s3a.tableSummary(g.store.tableBuckets["lake"], g.store.tables[[3]string{"lake", table.Namespace[0], table.Name}]); table != want {
				t.Errorf("listed %+v, want %+v", table, want)
			}
		}
		return names, page.ContinuationToken
	}
	if names, token := list(arn, "", ""); names != nil || token != "" {
		t.Errorf("none: %q, %q", names, token)
	}
	all := []string{"eu.t0", "eu.t2", "eu.t4", "sales.t1", "sales.t3"}
	for i := range 5 {
		g.createTable(t, "lake", []string{"eu", "sales"}[i%2], "t"+strconv.Itoa(i))
	}
	for limit := 1; limit <= 6; limit++ {
		names, token := list(arn, "maxTables="+strconv.Itoa(limit), "")
		for pages := 1; token != "" && pages < 9; pages++ {
			var next []string
			next, token = list(arn, "maxTables="+strconv.Itoa(limit)+"&continuationToken="+token, "")
			if len(next) == 0 || len(next) > limit {
				t.Errorf("a page of %d has %q", limit, next)
			}
			names = append(names, next...)
		}
		if !slices.Equal(names, all) {
			t.Errorf("pages of %d: %q, want %q", limit, names, all)
		}
	}
	if names, _ := list(arn, "namespace=sales", ""); !slices.Equal(names, all[3:]) {
		t.Errorf("in a namespace: %q", names)
	}
	if names, token := list(arn, "prefix=t2&maxTables=1", ""); !slices.Equal(names, all[1:2]) || token != "" {
		t.Errorf("with a prefix: %q, %q", names, token)
	}
	list(arn, "maxTables=1001", "BadRequestException")
	list(arn, "namespace=Sales", "BadRequestException")
	list(arn, "namespace=missing", "NotFoundException")
	list("lake", "", "BadRequestException")
	list(url.PathEscape(testTableBucketARN("missing")), "", "NotFoundException")
}

func TestDeleteTable(t *testing.T) {
	g := newTablesGateway(t)
	path := g.createNamespace(t, "lake", "sales")
	table := g.createTable(t, "lake", "sales", "orders")
	volume := g.seaweed.addVolume(t, "7", nil)
	if resp, body := g.send(t, "PUT", "/"+table.Bucket+"/data/a", "hello"); resp.StatusCode != http.StatusOK {
		t.Fatalf("PutObject: status %d, %s", resp.StatusCode, body)
	}
	delete := func(path, code string) {
		t.Helper()
		resp, body := g.tables(t, "DELETE", path, "")
		checkTables(t, path, resp, body, code, nil)
	}
	delete("/namespaces/"+path, "ConflictException")
	delete("/tables/"+path+"/orders?versionToken=other", "ConflictException")
	delete("/tables/"+path+"/Orders", "BadRequestException")
	delete("/tables/"+path+"/orders2", "NotFoundException")
	if resp, body := g.do(t, "GET", "/"+table.Bucket+"/data/a"); body != "hello" {
		t.Errorf("GetObject: status %d, %s", resp.StatusCode, body)
	}
	delete("/tables/"+path+"/orders?versionToken=token-of-orders", "")
	delete("/tables/"+path+"/orders", "NotFoundException")
	if resp, body := g.do(t, "GET", "/"+table.Bucket+"/data/a"); errorCode(body) != "NoSuchBucket" {
		t.Errorf("GetObject after the deletion: status %d, %s", resp.StatusCode, body)
	}
	if err := g.store.DiscardDeletedTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
	g.createTable(t, "lake", "sales", "orders")
	delete("/tables/"+path+"/orders", "")
	delete("/namespaces/"+path, "")
}

// errorCode returns the code in an error of S3.
func errorCode(body string) string {
	var document struct{ Code string }
	xml.Unmarshal([]byte(body), &document)
	return document.Code
}

// Only some operations of S3 can be done with the files of a table.
func TestTableStorage(t *testing.T) {
	g := newTablesGateway(t)
	g.createNamespace(t, "lake", "sales")
	bucket := g.createTable(t, "lake", "sales", "orders").Bucket
	g.seaweed.addVolume(t, "7", nil)
	client := g.signedClient(t)
	key := aws.String("data/a b.parquet")
	content := bytes.Repeat([]byte("0123456789abcdef"), 1000)
	put := func(bucket string) error {
		_, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: &bucket, Key: key, Body: bytes.NewReader(content)})
		return err
	}
	if err := errors.Join(put(bucket), put("bkt")); err != nil {
		t.Fatal(err)
	}
	object, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: &bucket, Key: key, Range: aws.String("bytes=5-")})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(object.Body); err != nil || !bytes.Equal(got, content[5:]) {
		t.Errorf("read %d bytes, %v", len(got), err)
	}
	if _, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: &bucket, Key: key}); err != nil {
		t.Error(err)
	}
	for _, complete := range []bool{true, false} {
		upload, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: &bucket, Key: key})
		if err != nil {
			t.Fatal(err)
		}
		part, err := client.UploadPart(t.Context(), &s3.UploadPartInput{Bucket: &bucket, Key: key, UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(content)})
		if err != nil {
			t.Fatal(err)
		}
		if parts, err := client.ListParts(t.Context(), &s3.ListPartsInput{Bucket: &bucket, Key: key, UploadId: upload.UploadId}); err != nil || len(parts.Parts) != 1 {
			t.Errorf("ListParts: %+v, %v", parts, err)
		}
		if complete {
			_, err = client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{Bucket: &bucket, Key: key, UploadId: upload.UploadId,
				MultipartUpload: &s3types.CompletedMultipartUpload{Parts: []s3types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag, ChecksumCRC32: part.ChecksumCRC32}}}})
		} else {
			_, err = client.AbortMultipartUpload(t.Context(), &s3.AbortMultipartUploadInput{Bucket: &bucket, Key: key, UploadId: upload.UploadId})
		}
		if err != nil {
			t.Error(err)
		}
	}

	g.Config.Handler = g.s3a.newRouter() // without authentication
	id := strings.Repeat("a", 32)
	if err := g.store.CreateUpload(t.Context(), "bkt", "copy", id, &UploadMetadata{}); err != nil {
		t.Fatal(err)
	}
	const document = `<Delete><Object><Key>data/a b.parquet</Key></Object></Delete>`
	for _, tt := range []struct {
		method, uri, body string
		headers           []string
		code              string
	}{
		{"DELETE", "/" + bucket + "/data/a%20b.parquet", "", nil, "MethodNotAllowed"},
		{"POST", "/" + bucket + "?delete", document, nil, "MethodNotAllowed"},
		{"GET", "/" + bucket, "", nil, "MethodNotAllowed"},
		{"GET", "/" + bucket + "?list-type=2", "", nil, "MethodNotAllowed"},
		{"GET", "/" + bucket + "?uploads", "", nil, "MethodNotAllowed"},
		{"GET", "/" + bucket + "?location", "", nil, "MethodNotAllowed"},
		{"GET", "/" + bucket + "/data/a%20b.parquet?tagging", "", nil, "MethodNotAllowed"},
		{"DELETE", "/" + bucket, "", nil, "MethodNotAllowed"},
		{"PUT", "/" + bucket, "", nil, "MethodNotAllowed"},
		{"PUT", "/other--table-s3", "", nil, "MethodNotAllowed"},
		{"GET", "/other--table-s3/k", "", nil, "NoSuchBucket"},
		{"PUT", "/" + bucket + "/copy", "", []string{"X-Amz-Copy-Source", "/bkt/data/a%20b.parquet"}, "MethodNotAllowed"},
		{"PUT", "/" + bucket + "/copy?partNumber=1&uploadId=a", "", []string{"X-Amz-Copy-Source", "/bkt/data/a%20b.parquet"}, "MethodNotAllowed"},
		{"PUT", "/bkt/copy", "", []string{"X-Amz-Copy-Source", "/" + bucket + "/data/a%20b.parquet"}, "MethodNotAllowed"},
		{"PUT", "/bkt/copy?partNumber=1&uploadId=" + id, "", []string{"X-Amz-Copy-Source", "/" + bucket + "/data/a%20b.parquet"}, "MethodNotAllowed"},
	} {
		if resp, body := g.send(t, tt.method, tt.uri, tt.body, tt.headers...); errorCode(body) != tt.code {
			t.Errorf("%s %s %s: status %d, %s; want %s", tt.method, tt.uri, tt.headers, resp.StatusCode, body, tt.code)
		}
	}
	if resp, _ := g.do(t, "HEAD", "/"+bucket); resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("HeadBucket: status %d", resp.StatusCode)
	}
	if _, body := g.do(t, "GET", "/"); strings.Contains(body, tableStorageSuffix) || !strings.Contains(body, "<Name>bkt</Name>") {
		t.Errorf("ListBuckets: %s", body)
	}
	if resp, body := g.do(t, "GET", "/"+bucket+"/data/a%20b.parquet"); body != string(content) {
		t.Errorf("the file after all this: status %d, %.200s", resp.StatusCode, body)
	}
}

func TestTablesSDK(t *testing.T) {
	g := newTablesGateway(t)
	g.createNamespace(t, "lake", "sales")
	arn, namespace, name := aws.String(testTableBucketARN("lake")), aws.String("sales"), aws.String("orders")
	client := g.signedTablesClient(t)
	begin := time.Now().Add(-time.Second)
	created, err := client.CreateTable(t.Context(), &s3tables.CreateTableInput{TableBucketARN: arn, Namespace: namespace, Name: name, Format: types.OpenTableFormatIceberg})
	if err != nil {
		t.Fatal(err)
	}
	conflict, missing := (*types.ConflictException)(nil), (*types.NotFoundException)(nil)
	if _, err := client.CreateTable(t.Context(), &s3tables.CreateTableInput{TableBucketARN: arn, Namespace: namespace, Name: name, Format: types.OpenTableFormatIceberg}); !errors.As(err, &conflict) {
		t.Errorf("CreateTable again: %v", err)
	}
	table, err := client.GetTable(t.Context(), &s3tables.GetTableInput{TableBucketARN: arn, Namespace: namespace, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	if *table.TableARN != *created.TableARN || *table.VersionToken != *created.VersionToken || table.CreatedAt.Before(begin) || !table.ModifiedAt.Equal(*table.CreatedAt) ||
		table.MetadataLocation != nil || !strings.HasPrefix(*table.WarehouseLocation, "s3://") || !strings.HasSuffix(*table.WarehouseLocation, "--table-s3") || table.Type != types.TableTypeCustomer {
		t.Errorf("GetTable: %+v", table)
	}
	byARN, err := client.GetTable(t.Context(), &s3tables.GetTableInput{TableArn: created.TableARN})
	if err != nil {
		t.Fatal(err)
	}
	if *byARN.Name != *name || *byARN.WarehouseLocation != *table.WarehouseLocation {
		t.Errorf("GetTable by ARN: %+v", byARN)
	}
	pages := s3tables.NewListTablesPaginator(client, &s3tables.ListTablesInput{TableBucketARN: arn, MaxTables: aws.Int32(1)})
	if _, err := client.CreateTable(t.Context(), &s3tables.CreateTableInput{TableBucketARN: arn, Namespace: namespace, Name: aws.String("customers"), Format: types.OpenTableFormatIceberg}); err != nil {
		t.Fatal(err)
	}
	var names []string
	for pages.HasMorePages() {
		page, err := pages.NextPage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, table := range page.Tables {
			names = append(names, *table.Name)
		}
	}
	if !slices.Equal(names, []string{"customers", "orders"}) {
		t.Errorf("ListTables: %q", names)
	}
	if _, err := client.DeleteTable(t.Context(), &s3tables.DeleteTableInput{TableBucketARN: arn, Namespace: namespace, Name: name, VersionToken: aws.String("old")}); !errors.As(err, &conflict) {
		t.Errorf("DeleteTable with another token: %v", err)
	}
	if _, err := client.DeleteTable(t.Context(), &s3tables.DeleteTableInput{TableBucketARN: arn, Namespace: namespace, Name: name, VersionToken: created.VersionToken}); err != nil {
		t.Errorf("DeleteTable: %v", err)
	}
	if _, err := client.GetTable(t.Context(), &s3tables.GetTableInput{TableArn: created.TableARN}); !errors.As(err, &missing) {
		t.Errorf("GetTable of a deleted table: %v", err)
	}
}
