package s3api

import (
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3tables"
	"github.com/aws/aws-sdk-go-v2/service/s3tables/types"
)

func TestCreateTableBucket(t *testing.T) {
	g := newTablesGateway(t)
	for _, tt := range []struct{ body, code string }{
		{`{"name": "lake"}`, ""},
		{`{"name": "lake"}`, "ConflictException"},
		{`{"name": "bkt", "tags": {}, "encryptionConfiguration": null, "storageClassConfiguration": {"storageClass": "STANDARD"}}`, ""},
		{`{"name": "lake2", "tags": {"a": "b"}}`, "BadRequestException"},
		{`{"name": "lake2", "encryptionConfiguration": {"sseAlgorithm": "AES256"}}`, "BadRequestException"},
		{`{"name": "lake2", "storageClassConfiguration": {"storageClass": "INTELLIGENT_TIERING"}}`, "BadRequestException"},
		{`{}`, "BadRequestException"},
		{`{"name": "Lake"}`, "BadRequestException"},
	} {
		var result struct{ ARN string }
		resp, body := g.tables(t, "PUT", "/buckets", tt.body)
		checkTables(t, tt.body, resp, body, tt.code, &result)
		if want := testTableBucketARN(strings.Split(tt.body+`"""`, `"`)[3]); tt.code == "" && result.ARN != want {
			t.Errorf("%s: ARN %s, want %s", tt.body, result.ARN, want)
		}
	}
	if len(g.store.tableBuckets) != 2 {
		t.Errorf("table buckets: %v", g.store.tableBuckets)
	}
}

func TestTableBucketName(t *testing.T) {
	for _, name := range []string{"abc", "0-9", "a--b", strings.Repeat("a", 63), "my-aws", "table-s3"} {
		if err := checkTableBucketName(name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, name := range []string{"", "ab", strings.Repeat("a", 64), "a.b", "a_b", "abC", "-ab", "ab-", "a/b", "ab\n", "xn--a", "sthree-a", "amzn-s3-demo-a", "aws-a", "awsome", "a-s3alias", "a--ol-s3", "a--x-s3", "a--table-s3"} {
		if checkTableBucketName(name) == nil {
			t.Errorf("%q is a name", name)
		}
	}
}

func TestGetTableBucket(t *testing.T) {
	g := newTablesGateway(t)
	bucket := &TableBucketMetadata{Name: "lake", ID: "a-b", Created: testModified}
	if err := g.store.CreateTableBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	path := "/buckets/" + url.PathEscape(testTableBucketARN("lake"))
	var got tableBucketSummary
	resp, body := g.tables(t, "GET", path, "")
	checkTables(t, "get", resp, body, "", &got)
	want := tableBucketSummary{testTableBucketARN("lake"), "2026-01-02T03:04:05.000Z", "lake", testAccountID, "a-b", "customer"}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
	resp, body = g.tables(t, "DELETE", path, "")
	checkTables(t, "delete", resp, body, "", nil)
	for _, method := range []string{"GET", "DELETE"} {
		resp, body = g.tables(t, method, path, "")
		checkTables(t, method+" after the deletion", resp, body, "NotFoundException", nil)
	}
	resp, body = g.tables(t, "DELETE", "/buckets/lake", "")
	checkTables(t, "delete without an ARN", resp, body, "BadRequestException", nil)
}

func TestListTableBuckets(t *testing.T) {
	g := newTablesGateway(t)
	type result struct {
		ContinuationToken *string
		TableBuckets      []tableBucketSummary
	}
	list := func(query, code string) (names []string, token string) {
		t.Helper()
		var page result
		resp, body := g.tables(t, "GET", "/buckets?"+query, "")
		checkTables(t, query, resp, body, code, &page)
		if code == "" && page.TableBuckets == nil {
			t.Errorf("%s: no list in %s", query, body)
		}
		for _, bucket := range page.TableBuckets {
			names = append(names, bucket.Name)
			if want := g.s3a.tableBucketSummary(g.store.tableBuckets[bucket.Name]); bucket != want {
				t.Errorf("listed %+v, want %+v", bucket, want)
			}
		}
		return names, aws.ToString(page.ContinuationToken)
	}
	if names, token := list("", ""); names != nil || token != "" {
		t.Errorf("none: %q, %q", names, token)
	}
	var all []string
	for i := range 1001 {
		all = append(all, "lake"+strconv.Itoa(1000+i))
		if err := g.store.CreateTableBucket(t.Context(), &TableBucketMetadata{Name: all[i], ID: strconv.Itoa(i), Created: testModified}); err != nil {
			t.Fatal(err)
		}
	}
	names, token := list("", "")
	if !slices.Equal(names, all[:1000]) || token == "" {
		t.Errorf("first page: %d, %q", len(names), token)
	}
	if names, token = list("continuationToken="+token, ""); !slices.Equal(names, all[1000:]) || token != "" {
		t.Errorf("last page: %q, %q", names, token)
	}
	if names, token = list("prefix=lake200&maxBuckets=1", ""); !slices.Equal(names, all[1000:]) || token != "" {
		t.Errorf("one page: %q, %q", names, token)
	}
	names, token = list("prefix=lake1&maxBuckets=2&type=customer", "")
	if next, _ := list("prefix=lake1&maxBuckets=2&continuationToken="+token, ""); !slices.Equal(append(names, next...), all[:4]) {
		t.Errorf("two pages: %q, %q", names, next)
	}
	if names, token = list("type=aws", ""); names != nil || token != "" {
		t.Errorf("of AWS: %q, %q", names, token)
	}
	for _, query := range []string{"maxBuckets=0", "maxBuckets=1001", "maxBuckets=a", "maxBuckets=-1", "type=a", "prefix=%FF", "continuationToken=*"} {
		list(query, "BadRequestException")
	}
}

func TestTableBucketsSDK(t *testing.T) {
	g := newTablesGateway(t)
	client := g.signedTablesClient(t)
	begin := time.Now().Add(-time.Second)
	created, err := client.CreateTableBucket(t.Context(), &s3tables.CreateTableBucketInput{Name: aws.String("lake")})
	if err != nil {
		t.Fatal(err)
	}
	if exists := (*types.ConflictException)(nil); true {
		if _, err := client.CreateTableBucket(t.Context(), &s3tables.CreateTableBucketInput{Name: aws.String("lake")}); !errors.As(err, &exists) || exists.ErrorMessage() != ErrTableBucketExists.Message {
			t.Errorf("CreateTableBucket again: %v", err)
		}
	}
	got, err := client.GetTableBucket(t.Context(), &s3tables.GetTableBucketInput{TableBucketARN: created.Arn})
	if err != nil {
		t.Fatal(err)
	}
	if *got.Arn != testTableBucketARN("lake") || *got.Name != "lake" || *got.OwnerAccountId != testAccountID || got.CreatedAt.Before(begin) || got.Type != types.TableBucketTypeCustomer ||
		!regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(*got.TableBucketId) {
		t.Errorf("GetTableBucket: %+v", got)
	}
	if _, err := client.CreateTableBucket(t.Context(), &s3tables.CreateTableBucketInput{Name: aws.String("lake2")}); err != nil {
		t.Fatal(err)
	}
	var names []string
	for pages := s3tables.NewListTableBucketsPaginator(client, &s3tables.ListTableBucketsInput{MaxBuckets: aws.Int32(1), Prefix: aws.String("la")}); pages.HasMorePages(); {
		page, err := pages.NextPage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, bucket := range page.TableBuckets {
			names = append(names, *bucket.Name)
		}
	}
	if !slices.Equal(names, []string{"lake", "lake2"}) {
		t.Errorf("ListTableBuckets: %q", names)
	}
	if _, err := client.DeleteTableBucket(t.Context(), &s3tables.DeleteTableBucketInput{TableBucketARN: created.Arn}); err != nil {
		t.Errorf("DeleteTableBucket: %v", err)
	}
	if missing := (*types.NotFoundException)(nil); true {
		if _, err := client.GetTableBucket(t.Context(), &s3tables.GetTableBucketInput{TableBucketARN: created.Arn}); !errors.As(err, &missing) {
			t.Errorf("GetTableBucket after the deletion: %v", err)
		}
	}
}
