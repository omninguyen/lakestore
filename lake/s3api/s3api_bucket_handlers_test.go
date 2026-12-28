package s3api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

func createBucket(t *testing.T, s3a *S3ApiServer, uri, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("PUT", uri, strings.NewReader(body))
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	s3a.newRouter().ServeHTTP(w, r)
	return w
}

func checkCode(t *testing.T, name string, w *httptest.ResponseRecorder, want *s3Error) {
	t.Helper()
	if want == nil {
		if w.Code != http.StatusOK || w.Body.Len() != 0 {
			t.Errorf("%s: status %d, %s", name, w.Code, w.Body)
		}
	} else if w.Code != want.Status || !strings.Contains(w.Body.String(), "<Code>"+want.Code+"</Code>") {
		t.Errorf("%s: status %d, %s; want %s", name, w.Code, w.Body, want.Code)
	}
}

func TestCreateBucket(t *testing.T) {
	const hcm = `<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>hcm</LocationConstraint></CreateBucketConfiguration>`
	sum := func(s string) string {
		h := sha256.Sum256([]byte(s))
		return hex.EncodeToString(h[:])
	}
	for _, tt := range []struct {
		name, uri, body string
		headers         []string
		want            *s3Error // nil if the bucket must be created
	}{
		{"plain", "/new", "", nil, nil},
		{"slash", "/new/", "", nil, nil},
		{"SDK", "/new?x-id=CreateBucket", "", nil, nil},
		{"presigned", "/new?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=c&X-Amz-Date=d&X-Amz-Expires=1&X-Amz-SignedHeaders=host&X-Amz-Signature=0", "", nil, nil},
		{"region", "/new", hcm, nil, nil},
		{"no namespace", "/new", `<CreateBucketConfiguration><LocationConstraint>hcm</LocationConstraint></CreateBucketConfiguration>`, nil, nil},
		{"empty configuration", "/new", `<CreateBucketConfiguration/>`, nil, nil},
		{"defaults", "/new", "", []string{"x-amz-acl", "private", "x-amz-object-ownership", "BucketOwnerEnforced", "x-amz-bucket-object-lock-enabled", "false", "x-amz-bucket-namespace", "global"}, nil},
		{"signed body", "/new", hcm, []string{"x-amz-content-sha256", sum(hcm)}, nil},
		{"unsigned body", "/new", hcm, []string{"x-amz-content-sha256", "UNSIGNED-PAYLOAD"}, nil},

		{"other body", "/new", hcm, []string{"x-amz-content-sha256", sum("")}, errContentSHA256Mismatch},
		{"missing body", "/new", "", []string{"x-amz-content-sha256", sum(hcm)}, errContentSHA256Mismatch},
		{"invalid hash", "/new", "", []string{"x-amz-content-sha256", "abc"}, errInvalidContentSHA256},
		{"short hash", "/new", "", []string{"x-amz-content-sha256", "abcd"}, errInvalidContentSHA256},
		{"streaming body", "/new", hcm, []string{"x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"}, errNotImplemented},
		{"other region", "/new", strings.Replace(hcm, "hcm", "hanoi", 1), nil, errInvalidLocationConstraint},
		{"not XML", "/new", `{"region": "hcm"}`, nil, errMalformedXML},
		{"cut XML", "/new", hcm[:len(hcm)-5], nil, errMalformedXML},
		{"other XML", "/new", `<VersioningConfiguration/>`, nil, errMalformedXML},
		{"large body", "/new", hcm + strings.Repeat(" ", 64<<10), nil, errMalformedXML},
		{"directory bucket", "/new", `<CreateBucketConfiguration><Bucket><Type>Directory</Type></Bucket></CreateBucketConfiguration>`, nil, errNotImplemented},
		{"zone", "/new", `<CreateBucketConfiguration><Location/></CreateBucketConfiguration>`, nil, errNotImplemented},
		{"tags", "/new", `<CreateBucketConfiguration><Tags/></CreateBucketConfiguration>`, nil, errNotImplemented},
		{"public", "/new", "", []string{"x-amz-acl", "public-read"}, errNotImplemented},
		{"grant", "/new", "", []string{"x-amz-grant-read", "id=1"}, errNotImplemented},
		{"object lock", "/new", "", []string{"x-amz-bucket-object-lock-enabled", "true"}, errNotImplemented},
		{"ownership", "/new", "", []string{"x-amz-object-ownership", "ObjectWriter"}, errNotImplemented},
		{"public in the query", "/new?X-Amz-Acl=public-read", "", nil, errNotImplemented},
		{"policy", "/new?policy", "", nil, errNotImplemented},
		{"unknown setting", "/new/?publicAccessBlock", "", nil, errNotImplemented},
		{"invalid name", "/New", "", nil, errInvalidBucketName},
		{"reserved prefix", "/xn--new", "", nil, errInvalidBucketName},
		{"reserved suffix", "/new-s3alias", "", nil, errInvalidBucketName},
	} {
		store := newMemoryStore()
		w := createBucket(t, &S3ApiServer{log: slog.New(slog.DiscardHandler), region: "hcm", metadata: store}, tt.uri, tt.body, tt.headers...)
		checkCode(t, tt.name, w, tt.want)
		if tt.want == nil && w.Header().Get("Location") != "/new" {
			t.Errorf("%s: Location %q", tt.name, w.Header().Get("Location"))
		}
		if created := store.buckets["new"] != nil; created != (tt.want == nil) || len(store.buckets) > 1 {
			t.Errorf("%s: buckets %v", tt.name, store.buckets)
		}
	}
}

func TestCreateExistingBucket(t *testing.T) {
	for region, want := range map[string]*s3Error{"us-east-1": nil, "hcm": ErrBucketAlreadyOwnedByYou} {
		store := newMemoryStore()
		store.buckets["bkt"] = map[string]*ObjectMetadata{"key": {}}
		w := createBucket(t, &S3ApiServer{log: slog.New(slog.DiscardHandler), region: region, metadata: store}, "/bkt", "")
		checkCode(t, region, w, want)
		if store.buckets["bkt"]["key"] == nil {
			t.Errorf("%s: the bucket lost its objects", region)
		}
	}
}

func TestCreateBucketSDK(t *testing.T) {
	store := newMemoryStore()
	s3a := &S3ApiServer{log: slog.New(slog.DiscardHandler), iam: testIAM(t), region: "us-east-1", metadata: store}
	srv := httptest.NewServer(s3a.newRouter())
	defer srv.Close()
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
	if out, err := client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String("new")}); err != nil || *out.Location != "/new" || store.buckets["new"] == nil {
		t.Errorf("CreateBucket: %+v, %v", out, err)
	}
	_, err := client.CreateBucket(t.Context(), &s3.CreateBucketInput{
		Bucket:                    aws.String("other"),
		CreateBucketConfiguration: &types.CreateBucketConfiguration{LocationConstraint: types.BucketLocationConstraintEuWest1},
	})
	if err == nil || !strings.Contains(err.Error(), "InvalidLocationConstraint") {
		t.Errorf("CreateBucket in another region: %v", err)
	}
}

func TestReadBucket(t *testing.T) {
	g := newTestGateway(t)
	location := func(region string) string {
		return xml.Header + `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` + region + "</LocationConstraint>"
	}
	for region, want := range map[string]string{"us-east-1": location(""), "hcm": location("hcm")} {
		g.s3a.region = region
		for _, path := range []string{"/bkt", "/bkt/"} {
			resp, _ := g.do(t, "HEAD", path+"?x-id=HeadBucket")
			if h := resp.Header; resp.StatusCode != http.StatusOK || h.Get("x-amz-bucket-region") != region || h.Get("x-amz-access-point-alias") != "false" {
				t.Errorf("HEAD %s in %s: status %d, %v", path, region, resp.StatusCode, h)
			}
			if resp, body := g.do(t, "GET", path+"?location"); resp.StatusCode != http.StatusOK || body != want {
				t.Errorf("GET %s?location in %s: status %d, %s", path, region, resp.StatusCode, body)
			}
		}
	}
	if resp, _ := g.do(t, "HEAD", "/other"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("HEAD of a missing bucket: status %d", resp.StatusCode)
	}
	if resp, _ := g.do(t, "HEAD", "/bkt", "x-amz-expected-bucket-owner", "1"); resp.StatusCode != http.StatusNotImplemented {
		t.Errorf("HEAD with an expected owner: status %d", resp.StatusCode)
	}
	if _, body := g.do(t, "GET", "/other?location"); !strings.Contains(body, "NoSuchBucket") {
		t.Errorf("location of a missing bucket: %s", body)
	}
}

func TestDeleteBucket(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	for _, name := range []string{"plain", "slash", "uploads", "kept"} {
		if err := g.store.CreateBucket(t.Context(), name); err != nil {
			t.Fatal(err)
		}
	}
	created, err := g.signedClient(t).CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: aws.String("uploads"), Key: aws.String("k")})
	if err != nil {
		t.Fatal(err)
	}
	g.Config.Handler = g.s3a.newRouter()
	resp, body := g.put(t, "/uploads/k?partNumber=1&uploadId="+*created.UploadId, "data")
	checkPut(t, "part", resp, body, "")

	for _, tt := range []struct {
		uri, code string // empty if the bucket must be deleted
		headers   []string
	}{
		{"/plain", "", nil},
		{"/plain", "NoSuchBucket", nil},
		{"/slash/?x-id=DeleteBucket", "", nil},
		{"/uploads", "", nil},
		{"/bkt", "BucketNotEmpty", nil},
		{"/kept?force", "NotImplemented", nil},
		{"/kept?tagging", "NotImplemented", nil},
		{"/kept", "NotImplemented", []string{"x-amz-expected-bucket-owner", "1"}},
	} {
		resp, body := g.do(t, "DELETE", tt.uri, tt.headers...)
		if tt.code == "" {
			if resp.StatusCode != http.StatusNoContent || body != "" {
				t.Errorf("DELETE %s: status %d, %s", tt.uri, resp.StatusCode, body)
			}
		} else if !strings.Contains(body, "<Code>"+tt.code+"<") {
			t.Errorf("DELETE %s: status %d, %s; want %s", tt.uri, resp.StatusCode, body, tt.code)
		}
	}
	for uri, want := range map[string]int{"/plain": 404, "/slash": 404, "/uploads": 404, "/bkt": 200, "/bkt/key": 200, "/kept": 200} {
		if resp, _ := g.do(t, "HEAD", uri); resp.StatusCode != want {
			t.Errorf("HEAD %s: status %d, want %d", uri, resp.StatusCode, want)
		}
	}
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
}

// The data of an object is written before its metadata.
func TestDeleteBucketDuringPut(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	if err := g.store.CreateBucket(t.Context(), "gone"); err != nil {
		t.Fatal(err)
	}
	g.replaceStore(t, func(put func() error) error {
		if err := g.store.DeleteBucket(context.Background(), "gone"); err != nil {
			t.Error(err)
		}
		return put()
	})
	resp, body := g.put(t, "/gone/k", "data")
	checkPut(t, "PutObject", resp, body, "NoSuchBucket")
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
}

func TestListBuckets(t *testing.T) {
	store := newMemoryStore()
	s3a := &S3ApiServer{log: slog.New(slog.DiscardHandler), region: "hcm", metadata: store}
	srv := httptest.NewServer(s3a.newRouter())
	defer srv.Close()
	g := &testGateway{Server: srv}

	bucket := func(name, region string) string {
		if region != "" {
			region = "<BucketRegion>" + region + "</BucketRegion>"
		}
		return "<Bucket><Name>" + name + "</Name><CreationDate>2026-01-02T03:04:05.006Z</CreationDate>" + region + "</Bucket>"
	}
	check := func(query, want string) {
		t.Helper()
		resp, body := g.do(t, "GET", "/"+query)
		want = xml.Header + `<ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` + want + "</ListAllMyBucketsResult>"
		if resp.StatusCode != http.StatusOK || body != want {
			t.Errorf("GET /%s: status %d\n got %s\nwant %s", query, resp.StatusCode, body, want)
		}
	}
	check("", "<Buckets></Buckets>")
	for _, name := range []string{"logs-1", "data", "logs-2"} {
		if err := store.CreateBucket(t.Context(), name); err != nil {
			t.Fatal(err)
		}
		store.created[name] = time.Date(2026, 1, 2, 3, 4, 5, 6789000, time.UTC)
	}
	token := continuationToken
	check("?x-id=ListBuckets", "<Buckets>"+bucket("data", "")+bucket("logs-1", "")+bucket("logs-2", "")+"</Buckets>")
	check("?max-buckets=2", "<Buckets>"+bucket("data", "hcm")+bucket("logs-1", "hcm")+"</Buckets><ContinuationToken>"+token("logs-1")+"</ContinuationToken>")
	check("?max-buckets=2&continuation-token="+token("logs-1"), "<Buckets>"+bucket("logs-2", "hcm")+"</Buckets>")
	check("?max-buckets=3&bucket-region=hcm", "<Buckets>"+bucket("data", "hcm")+bucket("logs-1", "hcm")+bucket("logs-2", "hcm")+"</Buckets>")
	check("?prefix=logs", "<Buckets>"+bucket("logs-1", "hcm")+bucket("logs-2", "hcm")+"</Buckets><Prefix>logs</Prefix>")
	check("?prefix=x", "<Buckets></Buckets><Prefix>x</Prefix>")

	for query, code := range map[string]string{
		"max-buckets=0":             "InvalidArgument",
		"max-buckets=10001":         "InvalidArgument",
		"max-buckets=x":             "InvalidArgument",
		"continuation-token=logs-1": "InvalidArgument",
		"bucket-region=us-east-1":   "InvalidArgument",
		"prefix=%ff":                "InvalidURI",
	} {
		if resp, body := g.do(t, "GET", "/?"+query); !strings.Contains(body, "<Code>"+code+"<") {
			t.Errorf("GET /?%s: status %d, %s", query, resp.StatusCode, body)
		}
	}

	// Without parameters, clients expect all buckets at once.
	for i := range maxListedBuckets {
		if err := store.CreateBucket(t.Context(), fmt.Sprintf("many-%05d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for query, want := range map[string]int{"": maxListedBuckets + 3, "?bucket-region=hcm": maxListedBuckets} {
		_, body := g.do(t, "GET", "/"+query)
		if got := strings.Count(body, "<Bucket>"); got != want || strings.Contains(body, "ContinuationToken") != (query != "") {
			t.Errorf("GET /%s: %d buckets, want %d", query, got, want)
		}
	}
}

func TestBucketsSDK(t *testing.T) {
	g := newTestGateway(t)
	client := g.signedClient(t)
	for _, name := range []string{"one", "two"} {
		if err := g.store.CreateBucket(t.Context(), name); err != nil {
			t.Fatal(err)
		}
	}
	var names []string
	pages := s3.NewListBucketsPaginator(client, &s3.ListBucketsInput{MaxBuckets: aws.Int32(2)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, bucket := range page.Buckets {
			names = append(names, *bucket.Name)
			if time.Since(*bucket.CreationDate).Abs() > time.Minute {
				t.Errorf("%s was created %v", *bucket.Name, bucket.CreationDate)
			}
		}
	}
	if !slices.Equal(names, []string{"bkt", "one", "two"}) {
		t.Errorf("buckets: %v", names)
	}
	if _, err := client.HeadBucket(t.Context(), &s3.HeadBucketInput{Bucket: aws.String("bkt")}); err != nil {
		t.Errorf("HeadBucket: %v", err)
	}
	var missing *types.NotFound
	if _, err := client.HeadBucket(t.Context(), &s3.HeadBucketInput{Bucket: aws.String("other")}); !errors.As(err, &missing) {
		t.Errorf("HeadBucket of a missing bucket: %v", err)
	}
	var failed smithy.APIError
	if _, err := client.DeleteBucket(t.Context(), &s3.DeleteBucketInput{Bucket: aws.String("bkt")}); !errors.As(err, &failed) || failed.ErrorCode() != "BucketNotEmpty" {
		t.Errorf("DeleteBucket with objects: %v", err)
	}
	if _, err := client.DeleteBucket(t.Context(), &s3.DeleteBucketInput{Bucket: aws.String("one")}); err != nil || g.store.buckets["one"] != nil {
		t.Errorf("DeleteBucket: %v", err)
	}
	if out, err := client.GetBucketLocation(t.Context(), &s3.GetBucketLocationInput{Bucket: aws.String("bkt")}); err != nil || out.LocationConstraint != "" {
		t.Errorf("GetBucketLocation: %v, %v", out, err)
	}
}

// The hash is only known to be wrong at the end, so an error there must not be
// lost, however the body is read.
func TestVerifiedBody(t *testing.T) {
	sum := sha256.Sum256([]byte("hello"))
	for body, want := range map[string]error{"hello": nil, "hellO": errContentSHA256Mismatch, "hell": errContentSHA256Mismatch, "hello!": errContentSHA256Mismatch, "": errContentSHA256Mismatch} {
		for _, size := range []int{1, 5, 100} {
			r := &s3Request{Request: httptest.NewRequest("PUT", "/bkt", strings.NewReader(body))}
			r.Header.Set("x-amz-content-sha256", hex.EncodeToString(sum[:]))
			reader, err := r.verifiedBody(httptest.NewRecorder())
			if err != nil {
				t.Fatal(err)
			}
			n, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, struct{ io.Reader }{reader}, make([]byte, size))
			if !errors.Is(err, want) || int(n) != len(body) {
				t.Errorf("%q in reads of %d: %d bytes, %v; want %v", body, size, n, err, want)
			}
		}
	}
}
