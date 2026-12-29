package s3api

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// iceberg sends a request to the Iceberg REST catalog.
func (g *testGateway) iceberg(t *testing.T, method, path, body string) (*http.Response, string) {
	t.Helper()
	return g.tables(t, method, "/iceberg"+path, body)
}

// checkIceberg checks the response to a request to the Iceberg REST catalog. The
// type is that of the error, empty if it must succeed. Then result gets the
// document, unless there must be none.
func checkIceberg(t *testing.T, name string, resp *http.Response, body, kind string, result any) {
	t.Helper()
	status, ok := map[string]int{
		"":                              http.StatusOK,
		"BadRequestException":           http.StatusBadRequest,
		"ForbiddenException":            http.StatusForbidden,
		"NoSuchWarehouseException":      http.StatusNotFound,
		"NoSuchNamespaceException":      http.StatusNotFound,
		"NoSuchTableException":          http.StatusNotFound,
		"AlreadyExistsException":        http.StatusConflict,
		"NamespaceNotEmptyException":    http.StatusConflict,
		"CommitFailedException":         http.StatusConflict,
		"InternalServerError":           http.StatusInternalServerError,
		"UnsupportedOperationException": http.StatusNotImplemented,
	}[kind]
	if !ok {
		t.Fatalf("%s: no status for %s", name, kind)
	}
	if kind == "" && result == nil {
		if resp.StatusCode != http.StatusNoContent || body != "" {
			t.Errorf("%s: status %d, %s; want none", name, resp.StatusCode, body)
		}
		return
	}
	if resp.StatusCode != status || resp.Header.Get("Content-Type") != "application/json" {
		t.Errorf("%s: status %d, %s, want %d", name, resp.StatusCode, body, status)
		return
	}
	if resp.Request.Method == http.MethodHead {
		return
	}
	if kind == "" {
		if err := json.Unmarshal([]byte(body), result); err != nil {
			t.Errorf("%s: %v in %s", name, err, body)
		}
		return
	}
	var got struct {
		Error struct {
			Message, Type string
			Code          int
		}
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil || got.Error.Type != kind || got.Error.Code != status || got.Error.Message == "" {
		t.Errorf("%s: %s, want type %s", name, body, kind)
	}
}

func TestIcebergConfig(t *testing.T) {
	g := newTablesGateway(t)
	arn := g.createTableBucket(t, "lake")
	for query, kind := range map[string]string{
		"?warehouse=" + arn:                        "",
		"?warehouse=" + testTableBucketARN("lake"): "", // the slash need not be encoded here
		"":                "BadRequestException",
		"?warehouse=lake": "BadRequestException",
		"?warehouse=" + testTableBucketARN("missing"): "NoSuchWarehouseException",
	} {
		var config struct {
			Defaults, Overrides map[string]string
			Endpoints           []string
		}
		resp, body := g.iceberg(t, "GET", "/v1/config"+query, "")
		checkIceberg(t, query, resp, body, kind, &config)
		if kind != "" {
			continue
		}
		if config.Defaults == nil || config.Overrides["prefix"] != "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Flake" {
			t.Errorf("%s: %s", query, body)
		}
		// All that it lists must be there.
		for _, endpoint := range config.Endpoints {
			method, path, _ := strings.Cut(endpoint, " ")
			path = strings.NewReplacer("{prefix}", config.Overrides["prefix"], "{namespace}", "sales", "{table}", "orders").Replace(path)
			if resp, body := g.iceberg(t, method, path, "{}"); resp.StatusCode == http.StatusNotImplemented {
				t.Errorf("%s: %s", endpoint, body)
			}
		}
		if !slices.Contains(config.Endpoints, "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}") {
			t.Errorf("endpoints: %q", config.Endpoints)
		}
	}
}

func TestIcebergRoutes(t *testing.T) {
	g := newTablesGateway(t)
	arn := g.createTableBucket(t, "lake")
	for _, tt := range []struct{ method, path, kind string }{
		{"GET", "", "UnsupportedOperationException"},
		{"GET", "/v1/" + arn, "UnsupportedOperationException"},
		{"POST", "/v1/config", "UnsupportedOperationException"},
		{"GET", "/v1/" + arn + "/views", "UnsupportedOperationException"},
		{"POST", "/v1/" + arn + "/namespaces/sales/properties", "UnsupportedOperationException"},
		{"GET", "/v1/" + testTableBucketARN("lake") + "/namespaces", "UnsupportedOperationException"}, // the slash splits the ARN
		{"GET", "/v1/lake/namespaces", "BadRequestException"},
		{"GET", "/v1/" + arn + "/namespaces?a=%zz", "BadRequestException"},
		{"GET", "/v1/" + url.PathEscape(testTableBucketARN("missing")) + "/namespaces", "NoSuchWarehouseException"},
		// DuckDB does not encode the colons.
		{"GET", "/v1/" + strings.ReplaceAll(testTableBucketARN("lake"), "/", "%2F") + "/namespaces", ""},
		{"GET", "/v1/" + strings.ReplaceAll(arn, ":", "%3A") + "/namespaces", ""},
	} {
		resp, body := g.iceberg(t, tt.method, tt.path, "")
		checkIceberg(t, tt.method+" "+tt.path, resp, body, tt.kind, new(any))
	}
	// Without a signature for S3 Tables this is a bucket.
	if resp, _ := g.do(t, "PUT", "/iceberg"); resp.StatusCode != http.StatusOK {
		t.Errorf("PUT /iceberg for S3: status %d", resp.StatusCode)
	}
}

func TestIcebergErrors(t *testing.T) {
	for _, tt := range []struct {
		err    *s3Error
		status int
		kind   string
	}{
		{errSignatureDoesNotMatch, http.StatusForbidden, "ForbiddenException"},
		{errRequestTimeout, http.StatusBadRequest, "BadRequestException"},
		{errServiceUnavailable, http.StatusServiceUnavailable, "ServiceUnavailableException"},
		{errInternalError, http.StatusInternalServerError, "InternalServerError"},
		{errPreconditionFailed, http.StatusInternalServerError, "InternalServerError"}, // not one of this API
	} {
		w := httptest.NewRecorder()
		writeIcebergError(w, tt.err)
		if w.Code != tt.status || !strings.Contains(w.Body.String(), `"type":"`+tt.kind+`"`) {
			t.Errorf("%v: status %d, %s", tt.err, w.Code, w.Body)
		}
	}
}

// Clients in Java send the hash of a body in base64, but sign it in hexadecimal.
func TestIcebergAuthentication(t *testing.T) {
	g := newTablesGateway(t)
	g.s3a.iam = testIAM(t)
	arn := g.createTableBucket(t, "lake")
	const body = `{"namespace": ["sales"]}`
	sum := sha256.Sum256([]byte(body))
	other := sha256.Sum256(nil)
	for _, tt := range []struct {
		name, method, path, body, header string
		status                           int
	}{
		{"as in Java", "POST", "/namespaces", body, base64.StdEncoding.EncodeToString(sum[:]), http.StatusOK},
		{"hexadecimal", "POST", "/namespaces", body, hex.EncodeToString(sum[:]), http.StatusOK},
		{"without the header", "POST", "/namespaces", body, "", http.StatusOK},
		{"wrong hash in base64", "POST", "/namespaces", body, base64.StdEncoding.EncodeToString(other[:]), http.StatusBadRequest},
		{"wrong hash", "POST", "/namespaces", body, emptySHA256, http.StatusBadRequest},
		{"no hash", "POST", "/namespaces", body, "abc", http.StatusBadRequest},
		{"empty body", "GET", "/namespaces", "", emptySHA256, http.StatusOK},
		// DuckDB signs the ARN as it is in the path.
		{"colons in the path", "GET", "", "", emptySHA256, http.StatusOK},
	} {
		clear(g.store.namespaces["lake"])
		uri := g.URL + "/iceberg/v1/" + strings.ReplaceAll(arn, ":", "%3A") + tt.path
		if tt.path == "" {
			uri = g.URL + "/iceberg/v1/" + strings.ReplaceAll(testTableBucketARN("lake"), "/", "%2F") + "/namespaces"
		}
		r, err := http.NewRequestWithContext(t.Context(), tt.method, uri, strings.NewReader(tt.body))
		if err != nil {
			t.Fatal(err)
		}
		if tt.header != "" {
			r.Header.Set("X-Amz-Content-Sha256", tt.header)
		}
		signed := sha256.Sum256([]byte(tt.body))
		if err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey}, r, fmt.Sprintf("%x", signed), tablesService, "us-east-1", time.Now()); err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tt.status {
			t.Errorf("%s: status %d, %s", tt.name, resp.StatusCode, got)
		}
	}
}

func TestIcebergList(t *testing.T) {
	names := make([]string, 2500)
	for i := range names {
		names[i] = fmt.Sprintf("n%04d", i)
	}
	calls := 0
	list := func(after string, limit int) ([]string, error) {
		calls++
		if limit > maxListedTables+1 {
			t.Errorf("limit %d", limit)
		}
		i, found := slices.BinarySearch(names, after)
		if found {
			i++
		}
		return names[i:min(i+limit, len(names))], nil
	}
	get := func(query string) ([]string, string, error) {
		calls = 0
		r := &s3Request{Request: httptest.NewRequest("GET", "/?"+query, nil)}
		return icebergList(r, list, func(name string) string { return name })
	}
	for query, wantCalls := range map[string]int{"": 3, "pageSize=600": 5, "pageSize=2500": 3} {
		if all, token, err := get(query); err != nil || token != "" || !slices.Equal(all, names) || calls != wantCalls {
			t.Errorf("without a token, %q: %d items in %d calls, %q, %v", query, len(all), calls, token, err)
		}
	}
	for size, want := range map[int]int{0: 1000, 1250: 1000, 7: 7} {
		query := "pageToken="
		if size > 0 {
			query = "pageSize=" + strconv.Itoa(size) + "&" + query
		}
		var all []string
		token, first := "", 0
		for {
			items, next, err := get(query + token)
			if err != nil || calls != 1 {
				t.Fatalf("%s%s: %d calls, %v", query, token, calls, err)
			}
			first = max(first, len(items))
			all = append(all, items...)
			if token = next; token == "" {
				break
			}
		}
		if first != want || !slices.Equal(all, names) {
			t.Errorf("pages of %d: %d items, %d in the first", size, len(all), first)
		}
	}
	for _, query := range []string{"pageSize=0", "pageSize=-1", "pageSize=a", "pageToken=%21"} {
		if _, _, err := get(query); err == nil {
			t.Errorf("%s: no error", query)
		}
	}
}
