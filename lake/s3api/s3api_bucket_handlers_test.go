package s3api

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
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
		{"large body", "/new", hcm + strings.Repeat(" ", maxDocumentSize), nil, errMalformedXML},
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
