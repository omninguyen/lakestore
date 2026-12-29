package s3api

import (
	"errors"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3tables"
	"github.com/aws/aws-sdk-go-v2/service/s3tables/types"
)

// createTableBucket adds a table bucket to the store and returns its ARN as it is
// in a path.
func (g *testGateway) createTableBucket(t *testing.T, name string) string {
	t.Helper()
	if err := g.store.CreateTableBucket(t.Context(), &TableBucketMetadata{Name: name, ID: "id-of-" + name, Created: testModified}); err != nil {
		t.Fatal(err)
	}
	return url.PathEscape(testTableBucketARN(name))
}

func TestCreateNamespace(t *testing.T) {
	g := newTablesGateway(t)
	arn := g.createTableBucket(t, "lake")
	for _, tt := range []struct{ arn, body, code string }{
		{arn, `{"namespace": ["sales"]}`, ""},
		{arn, `{"namespace": ["sales"]}`, "ConflictException"},
		{url.PathEscape(testTableBucketARN("missing")), `{"namespace": ["sales"]}`, "NotFoundException"},
		{"lake", `{"namespace": ["sales"]}`, "BadRequestException"},
		{arn, `{"namespace": "sales2"}`, "BadRequestException"},
		{arn, `{"namespace": []}`, "BadRequestException"},
		{arn, `{"namespace": ["sales2", "eu"]}`, "BadRequestException"},
		{arn, `{"namespace": ["Sales2"]}`, "BadRequestException"},
		{arn, `{"namespace": ["sales2"], "properties": {}}`, "BadRequestException"},
	} {
		var result struct {
			Namespace      []string
			TableBucketARN string
		}
		resp, body := g.tables(t, "PUT", "/namespaces/"+tt.arn, tt.body)
		checkTables(t, tt.body, resp, body, tt.code, &result)
		if tt.code == "" && (!slices.Equal(result.Namespace, []string{"sales"}) || result.TableBucketARN != testTableBucketARN("lake")) {
			t.Errorf("%s: %s", tt.body, body)
		}
	}
	if len(g.store.namespaces["lake"]) != 1 {
		t.Errorf("namespaces: %v", g.store.namespaces)
	}
}

func TestNamespaceName(t *testing.T) {
	for _, name := range []string{"a", "0", "a_", "a__b", "my_aws", strings.Repeat("a", 255)} {
		if err := checkNamespace(name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, name := range []string{"", "_a", "a-b", "a.b", "a/b", "A", "é", "a\n", "aws", "aws_a", strings.Repeat("a", 256)} {
		if checkNamespace(name) == nil {
			t.Errorf("%q is a name", name)
		}
	}
}

func TestGetNamespace(t *testing.T) {
	g := newTablesGateway(t)
	arn := g.createTableBucket(t, "lake")
	missing := url.PathEscape(testTableBucketARN("missing"))
	if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: "sales", ID: "a-b", Created: testModified}); err != nil {
		t.Fatal(err)
	}
	var got namespaceSummary
	resp, body := g.tables(t, "GET", "/namespaces/"+arn+"/sales", "")
	checkTables(t, "get", resp, body, "", &got)
	want := namespaceSummary{"2026-01-02T03:04:05.000Z", testAccountID, [1]string{"sales"}, "a-b", testAccountID, "id-of-lake"}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
	resp, body = g.tables(t, "DELETE", "/buckets/"+arn, "")
	checkTables(t, "delete the table bucket", resp, body, "ConflictException", nil)
	resp, body = g.tables(t, "DELETE", "/namespaces/"+arn+"/sales", "")
	checkTables(t, "delete", resp, body, "", nil)
	for _, method := range []string{"GET", "DELETE"} {
		for path, code := range map[string]string{
			arn + "/sales":     "NotFoundException",
			missing + "/sales": "NotFoundException",
			arn + "/Sales":     "BadRequestException",
			arn + "/a%2Fb":     "BadRequestException",
			"lake/sales":       "BadRequestException",
		} {
			resp, body = g.tables(t, method, "/namespaces/"+path, "")
			checkTables(t, method+" "+path, resp, body, code, nil)
		}
	}
	resp, body = g.tables(t, "DELETE", "/buckets/"+arn, "")
	checkTables(t, "delete the empty table bucket", resp, body, "", nil)
}

func TestListNamespaces(t *testing.T) {
	g := newTablesGateway(t)
	arn := g.createTableBucket(t, "lake")
	list := func(arn, query, code string) (names []string, token string) {
		t.Helper()
		var page struct {
			ContinuationToken string
			Namespaces        []namespaceSummary
		}
		resp, body := g.tables(t, "GET", "/namespaces/"+arn+"?"+query, "")
		checkTables(t, query, resp, body, code, &page)
		if code == "" && page.Namespaces == nil {
			t.Errorf("%s: no list in %s", query, body)
		}
		for _, namespace := range page.Namespaces {
			names = append(names, namespace.Namespace[0])
			if want := g.s3a.namespaceSummary(g.store.tableBuckets["lake"], g.store.namespaces["lake"][namespace.Namespace[0]]); namespace != want {
				t.Errorf("listed %+v, want %+v", namespace, want)
			}
		}
		return names, page.ContinuationToken
	}
	if names, token := list(arn, "", ""); names != nil || token != "" {
		t.Errorf("none: %q, %q", names, token)
	}
	for i := range 5 {
		if err := g.store.CreateNamespace(t.Context(), "lake", &NamespaceMetadata{Name: "n" + strconv.Itoa(i), ID: strconv.Itoa(i), Created: testModified}); err != nil {
			t.Fatal(err)
		}
	}
	names, token := list(arn, "maxNamespaces=4", "")
	if next, last := list(arn, "maxNamespaces=4&continuationToken="+token, ""); !slices.Equal(append(names, next...), []string{"n0", "n1", "n2", "n3", "n4"}) || len(next) != 1 || last != "" {
		t.Errorf("two pages: %q, %q, %q", names, next, last)
	}
	if names, token = list(arn, "prefix=n3&maxNamespaces=1", ""); !slices.Equal(names, []string{"n3"}) || token != "" {
		t.Errorf("with a prefix: %q, %q", names, token)
	}
	list(arn, "maxNamespaces=0", "BadRequestException")
	list("lake", "", "BadRequestException")
	list(url.PathEscape(testTableBucketARN("missing")), "", "NotFoundException")
}

func TestNamespacesSDK(t *testing.T) {
	g := newTablesGateway(t)
	g.createTableBucket(t, "lake")
	arn := aws.String(testTableBucketARN("lake"))
	client := g.signedTablesClient(t)
	begin := time.Now().Add(-time.Second)
	created, err := client.CreateNamespace(t.Context(), &s3tables.CreateNamespaceInput{TableBucketARN: arn, Namespace: []string{"sales"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(created.Namespace, []string{"sales"}) || *created.TableBucketARN != *arn {
		t.Errorf("CreateNamespace: %+v", created)
	}
	got, err := client.GetNamespace(t.Context(), &s3tables.GetNamespaceInput{TableBucketARN: arn, Namespace: aws.String("sales")})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Namespace, []string{"sales"}) || got.CreatedAt.Before(begin) || *got.CreatedBy != testAccountID || *got.OwnerAccountId != testAccountID || *got.TableBucketId != "id-of-lake" || len(*got.NamespaceId) != 36 {
		t.Errorf("GetNamespace: %+v", got)
	}
	list, err := client.ListNamespaces(t.Context(), &s3tables.ListNamespacesInput{TableBucketARN: arn, Prefix: aws.String("s")})
	if err != nil || len(list.Namespaces) != 1 || *list.Namespaces[0].NamespaceId != *got.NamespaceId {
		t.Errorf("ListNamespaces: %+v, %v", list, err)
	}
	conflict := (*types.ConflictException)(nil)
	if _, err := client.DeleteTableBucket(t.Context(), &s3tables.DeleteTableBucketInput{TableBucketARN: arn}); !errors.As(err, &conflict) {
		t.Errorf("DeleteTableBucket: %v", err)
	}
	if _, err := client.DeleteNamespace(t.Context(), &s3tables.DeleteNamespaceInput{TableBucketARN: arn, Namespace: aws.String("sales")}); err != nil {
		t.Errorf("DeleteNamespace: %v", err)
	}
}
