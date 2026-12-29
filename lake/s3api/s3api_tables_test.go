package s3api

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3tables"
	"github.com/aws/smithy-go"
)

const testAccountID = "123456789012"

// newTablesGateway returns a gateway that owns table buckets.
func newTablesGateway(t *testing.T) *testGateway {
	g := newTestGateway(t)
	g.s3a.region, g.s3a.accountID = "us-east-1", testAccountID
	return g
}

func testTableBucketARN(name string) string {
	return "arn:aws:s3tables:us-east-1:" + testAccountID + ":bucket/" + name
}

// tables sends a request of S3 Tables. The path is for url.PathEscape as far as
// it has ARNs.
func (g *testGateway) tables(t *testing.T, method, path, body string) (*http.Response, string) {
	t.Helper()
	return g.send(t, method, path, body, "Authorization", "AWS4-HMAC-SHA256 Credential=A/20260102/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=0")
}

// checkTables checks the response to a request of S3 Tables. The code is empty if
// it must succeed, and then result gets the document.
func checkTables(t *testing.T, name string, resp *http.Response, body, code string, result any) {
	t.Helper()
	status := map[string]int{
		"":                             http.StatusOK,
		"BadRequestException":          http.StatusBadRequest,
		"ForbiddenException":           http.StatusForbidden,
		"NotFoundException":            http.StatusNotFound,
		"ConflictException":            http.StatusConflict,
		"InternalServerErrorException": http.StatusInternalServerError,
		"NotImplementedException":      http.StatusNotImplemented,
	}[code]
	if code == "" && result == nil {
		if resp.StatusCode != http.StatusNoContent || body != "" {
			t.Errorf("%s: status %d, %s; want none", name, resp.StatusCode, body)
		}
		return
	}
	message := struct{ Message string }{}
	if code != "" {
		result = &message
	}
	err := json.Unmarshal([]byte(body), result)
	if err != nil || resp.StatusCode != status || resp.Header.Get("X-Amzn-Errortype") != code || resp.Header.Get("Content-Type") != "application/json" || len(resp.Header.Get("X-Amzn-Requestid")) != 16 || (code != "") != (message.Message != "") {
		t.Errorf("%s: status %d, %v, %s; want code %q", name, resp.StatusCode, resp.Header, body, code)
	}
}

func TestTablesRoutes(t *testing.T) {
	g := newTablesGateway(t)
	arn := url.PathEscape(testTableBucketARN("lake"))
	for _, tt := range []struct{ method, path, code string }{
		{"GET", "/", "NotImplementedException"},
		{"POST", "/buckets", "NotImplementedException"},
		{"HEAD", "/buckets", ""},
		{"GET", "/buckets/", "NotImplementedException"},
		{"GET", "/buckets/" + arn + "/policy", "NotImplementedException"},
		{"PUT", "/buckets/" + arn + "/encryption", "NotImplementedException"},
		{"GET", "/bkt/key", "NotImplementedException"}, // an object, but not for this service
		{"PUT", "/bkt/other", "NotImplementedException"},
		{"GET", "/buckets/" + arn, "NotFoundException"},
		{"GET", "/buckets/bkt", "BadRequestException"},
		{"GET", "/buckets?a=%zz", "BadRequestException"},
		{"GET", "/buckets/" + url.PathEscape("arn:aws:s3tables:us-east-1:123456789012:bucket/a/b"), "BadRequestException"},
		{"GET", "/buckets/" + url.PathEscape("arn:aws:s3tables:us-east-1:12345678901:bucket/lake"), "BadRequestException"},
		{"GET", "/buckets/" + url.PathEscape("arn:aws:s3tables:us-east-1:123456789013:bucket/lake"), "NotFoundException"},
		{"GET", "/buckets/" + url.PathEscape("arn:aws:s3tables:us-east-2:123456789012:bucket/lake"), "NotFoundException"},
		{"GET", "/buckets/" + url.PathEscape("arn:aws-cn:s3tables:us-east-1:123456789012:bucket/lake"), "NotFoundException"},
	} {
		resp, body := g.tables(t, tt.method, tt.path, "")
		if tt.method == "HEAD" {
			if resp.StatusCode != http.StatusNotImplemented {
				t.Errorf("%s %s: status %d", tt.method, tt.path, resp.StatusCode)
			}
			continue
		}
		checkTables(t, tt.method+" "+tt.path, resp, body, tt.code, nil)
	}
	if _, err := g.store.GetObject(t.Context(), "bkt", "other"); !errors.Is(err, ErrNoSuchKey) {
		t.Errorf("a request of S3 Tables made an object: %v", err)
	}

	// The bucket "buckets" is one of S3, whatever its objects are called.
	for _, uri := range []string{"/buckets", "/buckets/" + arn} {
		if resp, body := g.send(t, "PUT", uri, ""); resp.StatusCode != http.StatusOK {
			t.Errorf("PUT %s for S3: status %d, %s", uri, resp.StatusCode, body)
		}
	}
	if _, err := g.store.GetObject(t.Context(), "buckets", testTableBucketARN("lake")); err != nil {
		t.Error(err)
	}
	resp, body := g.do(t, "GET", "/buckets?list-type=2")
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, "<Key>arn:") {
		t.Errorf("list of S3: %s", body)
	}
}

func TestForTables(t *testing.T) {
	for header, want := range map[string]bool{
		"": false,
		"AWS4-HMAC-SHA256 Credential=A/20260102/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=0": true,
		"AWS4-HMAC-SHA256 SignedHeaders=host,Signature=0,Credential=A/20260102/us-east-1/s3tables/aws4_request":   true,
		"AWS4-HMAC-SHA256 Credential=A/20260102/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=0":       false,
		"AWS4-HMAC-SHA256 Credential=A/20260102/s3tables/s3/aws4_request, SignedHeaders=host, Signature=0":        false,
		"AWS4-HMAC-SHA256 Credential=s3tables, SignedHeaders=host, Signature=0":                                   false,
	} {
		r := httptest.NewRequest("GET", "/buckets", nil)
		r.Header.Set("Authorization", header)
		if got := forTables(r, nil); got != want {
			t.Errorf("forTables with %q = %v", header, got)
		}
	}
}

func TestTablesBody(t *testing.T) {
	g := newTablesGateway(t)
	for name, tt := range map[string]struct{ body, code string }{
		"no body":       {"", "BadRequestException"},
		"not JSON":      {"<a/>", "BadRequestException"},
		"wrong type":    {`{"name": 1}`, "BadRequestException"},
		"unknown field": {`{"name": "lake", "policy": {}}`, "BadRequestException"},
		"too large":     {`{"name": "lake"` + strings.Repeat(" ", maxTablesBody) + "}", "BadRequestException"},
		"large":         {`{"name": "lake"` + strings.Repeat(" ", maxTablesBody-16) + "}", ""},
	} {
		resp, body := g.tables(t, "PUT", "/buckets", tt.body)
		checkTables(t, name, resp, body, tt.code, &struct{ ARN string }{})
	}
	resp, body := g.send(t, "PUT", "/buckets", `{"name": "lake2"}`, "Authorization", "AWS4-HMAC-SHA256 Credential=A/20260102/us-east-1/s3tables/aws4_request", "X-Amz-Content-Sha256", emptySHA256)
	checkTables(t, "wrong hash", resp, body, "BadRequestException", nil)
	if len(g.store.tableBuckets) != 1 {
		t.Errorf("table buckets: %v", g.store.tableBuckets)
	}
}

// signedTablesClient is for S3 Tables what signedClient is for S3.
func (g *testGateway) signedTablesClient(t *testing.T) *s3tables.Client {
	g.s3a.iam = testIAM(t)
	return s3tables.New(s3tables.Options{
		BaseEndpoint: aws.String(g.URL),
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
}

// changeRequest changes requests after they were signed.
type changeRequest func(*http.Request)

func (f changeRequest) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	f(r)
	return http.DefaultTransport.RoundTrip(r)
}

func TestTablesAuthentication(t *testing.T) {
	g := newTablesGateway(t)
	g.s3a.iam = testIAM(t)
	client := func(secretKey, region string, change func(*http.Request)) *s3tables.Client {
		return s3tables.New(s3tables.Options{
			BaseEndpoint: aws.String(g.URL),
			Region:       region,
			Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, secretKey, ""),
			HTTPClient:   &http.Client{Transport: changeRequest(change)},
		})
	}
	setBody := func(body string) func(r *http.Request) {
		return func(r *http.Request) {
			r.Body, r.ContentLength = http.NoBody, int64(len(body))
			if body != "" {
				r.Body = readCloser{strings.NewReader(body)}
			}
		}
	}
	for _, tt := range []struct {
		name, secretKey, region string
		change                  func(*http.Request)
		code                    string
	}{
		{"valid", testSecretKey, "us-east-1", func(*http.Request) {}, ""},
		{"same body", testSecretKey, "us-east-1", setBody(`{"name":"same-body"}`), ""},
		{"other body", testSecretKey, "us-east-1", setBody(`{"name":"other"}`), "ForbiddenException"},
		{"no body", testSecretKey, "us-east-1", setBody(""), "ForbiddenException"},
		{"other method", testSecretKey, "us-east-1", func(r *http.Request) { r.Method = "GET" }, "ForbiddenException"},
		{"other path", testSecretKey, "us-east-1", func(r *http.Request) { r.URL.Path = "/tables" }, "ForbiddenException"},
		{"more in the query", testSecretKey, "us-east-1", func(r *http.Request) { r.URL.RawQuery = "a=b" }, "ForbiddenException"},
		{"header not signed", testSecretKey, "us-east-1", func(r *http.Request) { r.Header.Set("X-Amz-Other", "a") }, "ForbiddenException"},
		{"wrong key", "secret", "us-east-1", func(*http.Request) {}, "ForbiddenException"},
		{"wrong region", testSecretKey, "eu-west-1", func(*http.Request) {}, "BadRequestException"},
		{"no date", testSecretKey, "us-east-1", func(r *http.Request) { r.Header.Del("X-Amz-Date") }, "BadRequestException"},
	} {
		_, err := client(tt.secretKey, tt.region, tt.change).CreateTableBucket(t.Context(), &s3tables.CreateTableBucketInput{Name: aws.String(strings.ReplaceAll(tt.name, " ", "-"))})
		code := ""
		if apiErr := smithy.APIError(nil); errors.As(err, &apiErr) {
			code = apiErr.ErrorCode()
		}
		if code != tt.code || (err != nil) != (tt.code != "") {
			t.Errorf("%s: %v, want code %q", tt.name, err, tt.code)
		}
	}
	if len(g.store.tableBuckets) != 2 {
		t.Errorf("table buckets: %v", g.store.tableBuckets)
	}

	// A signature for one service is not one for the other.
	for _, tt := range []struct{ from, to string }{{"s3tables", "s3"}, {"s3", "s3tables"}} {
		var resp *http.Response
		change := changeRequest(func(r *http.Request) {
			r.Header.Set("Authorization", strings.Replace(r.Header.Get("Authorization"), "/"+tt.from+"/", "/"+tt.to+"/", 1))
		})
		transport := &http.Client{Transport: roundTripper(func(r *http.Request) (_ *http.Response, err error) {
			resp, err = change.RoundTrip(r)
			return resp, err
		})}
		if tt.from == "s3" {
			s3.New(s3.Options{BaseEndpoint: aws.String(g.URL), Region: "us-east-1", UsePathStyle: true, HTTPClient: transport,
				Credentials: credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, "")}).HeadBucket(t.Context(), &s3.HeadBucketInput{Bucket: aws.String("bkt")})
		} else {
			c := client(testSecretKey, "us-east-1", nil)
			c.ListTableBuckets(t.Context(), &s3tables.ListTableBucketsInput{}, func(o *s3tables.Options) { o.HTTPClient = transport })
		}
		if resp == nil || resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusBadRequest {
			t.Errorf("a signature for %s was accepted for %s: %v", tt.from, tt.to, resp)
		}
	}
}

type readCloser struct{ *strings.Reader }

func (readCloser) Close() error { return nil }

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Only clients of S3 have to send the payload hash.
func TestPayloadHashHeader(t *testing.T) {
	g := newTablesGateway(t)
	g.s3a.iam = testIAM(t)
	const body = `{"name": "lake"}`
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
	for _, tt := range []struct {
		name, service, method, path, body, hash, header string
		status                                          int
	}{
		{"without the header", tablesService, "PUT", "/buckets", body, hash, "", http.StatusOK},
		{"with the header", tablesService, "PUT", "/buckets", body, hash, hash, http.StatusOK},
		{"unsigned payload", tablesService, "PUT", "/buckets", body, unsignedPayload, unsignedPayload, http.StatusOK},
		{"unsigned payload without the header", tablesService, "PUT", "/buckets", body, unsignedPayload, "", http.StatusForbidden},
		{"another body", tablesService, "PUT", "/buckets", body + " ", hash, hash, http.StatusBadRequest},
		{"S3", s3Service, "GET", "/bkt/key", "", emptySHA256, emptySHA256, http.StatusOK},
		{"S3 without the header", s3Service, "GET", "/bkt/key", "", emptySHA256, "", http.StatusBadRequest},
	} {
		clear(g.store.tableBuckets)
		r, err := http.NewRequestWithContext(t.Context(), tt.method, g.URL+tt.path, strings.NewReader(tt.body))
		if err != nil {
			t.Fatal(err)
		}
		if tt.header != "" {
			r.Header.Set("X-Amz-Content-Sha256", tt.header)
		}
		if err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey}, r, tt.hash, tt.service, "us-east-1", time.Now()); err != nil {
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
