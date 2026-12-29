package s3api

import (
	"encoding/xml"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// routeRequest sends a request through the router. It returns the request the
// GetObject handler got, or else the S3 error code of the response. For HEAD,
// which has no body, that is the text of the status.
func routeRequest(t *testing.T, method, uri string) (got *s3Request, code string) {
	t.Helper()
	router := newTestRouter(slog.New(slog.DiscardHandler), func(w http.ResponseWriter, r *s3Request) error {
		got = r
		return nil
	})
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(method, uri, nil))
	if got != nil {
		return got, ""
	}
	if w.Code < 400 {
		t.Fatalf("%s %.60s: status %d, Location %q", method, uri, w.Code, w.Header().Get("Location"))
	}
	if method == http.MethodHead {
		return nil, http.StatusText(w.Code)
	}
	var body errorResponse
	if err := xml.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s %.60s: body %q: %v", method, uri, w.Body, err)
	}
	return nil, body.Code
}

func TestBucketAndKey(t *testing.T) {
	longKey := strings.Repeat("k", maxKeyLength)
	tests := []struct {
		uri         string
		bucket, key string
		err         *s3Error
	}{
		// URIs as the AWS SDK for Go sends them.
		{uri: "/bkt/a/b.txt?x-id=GetObject", bucket: "bkt", key: "a/b.txt"},
		{uri: "/bkt/a//b?x-id=GetObject", bucket: "bkt", key: "a//b"},
		{uri: "/bkt/a/../b?x-id=GetObject", bucket: "bkt", key: "a/../b"},
		{uri: "/bkt/dir/?x-id=GetObject", bucket: "bkt", key: "dir/"},
		{uri: "/bkt/a%20b%2Bc?x-id=GetObject", bucket: "bkt", key: "a b+c"},
		{uri: "/bkt/%E1%BA%A3nh.png?x-id=GetObject", bucket: "bkt", key: "ảnh.png"},
		{uri: "/bkt//lead?x-id=GetObject", bucket: "bkt", key: "/lead"},

		{uri: "/bkt/a%2Fb", bucket: "bkt", key: "a/b"},
		{uri: "/bkt/a+b", bucket: "bkt", key: "a+b"},
		{uri: "/bkt/a%3Facl", bucket: "bkt", key: "a?acl"},
		{uri: "/bkt/a%2520b", bucket: "bkt", key: "a%20b"},
		{uri: "/bkt/a%2Fb%20c", bucket: "bkt", key: "a/b c"},
		{uri: "/bkt/a%0Ab", bucket: "bkt", key: "a\nb"},

		{uri: "/bkt/" + longKey, bucket: "bkt", key: longKey},
		{uri: "/bkt/" + longKey + "k", err: errKeyTooLong},
		{uri: "/bkt/" + strings.Repeat("%E1%BA%A3", 341) + "k", bucket: "bkt", key: strings.Repeat("ả", 341) + "k"},
		{uri: "/bkt/" + strings.Repeat("%E1%BA%A3", 342), err: errKeyTooLong},
		{uri: "/bkt/%FF", err: errInvalidURI},

		// The examples in the AWS documentation.
		{uri: "/bkt/videos/2014/../../video1.wmv", bucket: "bkt", key: "videos/2014/../../video1.wmv"},
		{uri: "/bkt/videos/../../video1.wmv", err: errInvalidURI},
		{uri: "/bkt/videos/../../2014/video1.wmv", err: errInvalidURI},
		{uri: "/bkt/folder/..backup/file.txt", bucket: "bkt", key: "folder/..backup/file.txt"},
		{uri: "/bkt/../other/secret", err: errInvalidURI},
		{uri: "/bkt/%2e%2e/other/secret", err: errInvalidURI},
		{uri: "/bkt/./../x", err: errInvalidURI},

		{uri: "/b%2Fkt/key", err: errInvalidBucketName},
		{uri: "/../bkt/key", err: errInvalidBucketName},
	}
	for _, tt := range tests {
		got, code := routeRequest(t, "GET", tt.uri)
		switch {
		case tt.err != nil:
			if code != tt.err.Code {
				t.Errorf("GET %.60s: error %q, want %q", tt.uri, code, tt.err.Code)
			}
		case got == nil:
			t.Errorf("GET %.60s: error %q", tt.uri, code)
		case got.Bucket != tt.bucket || got.Key != tt.key:
			t.Errorf("GET %.60s: bucket %q, key %.60q; want %q, %.60q", tt.uri, got.Bucket, got.Key, tt.bucket, tt.key)
		}
	}
}

func TestValidBucketName(t *testing.T) {
	for _, name := range []string{"abc", "my-bucket", "my.bucket.1", "123", "1.2.3", strings.Repeat("a", 63)} {
		if !validBucketName(name) {
			t.Errorf("validBucketName(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"", "ab", strings.Repeat("a", 64), "MyBucket", "my_bucket", "-abc", "abc-", ".abc", "abc.", "a..b", "192.168.5.4", "999.1.1.1", "bkt\n", "bucké"} {
		if validBucketName(name) {
			t.Errorf("validBucketName(%q) = true, want false", name)
		}
	}
}

func TestRoute(t *testing.T) {
	tests := []struct {
		method, uri string
		err         *s3Error // nil if this is GetObject
	}{
		{"GET", "/bkt/key", nil},
		{"GET", "/bkt/key?x-id=GetObject", nil},
		{"GET", "/bkt/key?response-content-type=text%2Fplain", nil},
		{"GET", "/bkt/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=0", nil},
		{"GET", "/bkt/key?unknown=1", nil},
		{"GET", "/bkt/key?ACL", nil}, // names are case sensitive
		{"GET", "/bkt/acl", nil},

		{"GET", "/bkt/key?acl", errNotImplemented},
		{"GET", "/bkt/key?acl=", errNotImplemented},
		{"GET", "/bkt/key?%61cl", errNotImplemented},
		{"GET", "/bkt/key?x-id=GetObject&annotation&annotationName=a", errNotImplemented},
		{"GET", "/bkt/key?attributes", errNotImplemented},
		{"GET", "/bkt/key?legal-hold", errNotImplemented},
		{"GET", "/bkt/key?retention", errNotImplemented},
		{"GET", "/bkt/key?tagging&versionId=v", errNotImplemented},
		{"HEAD", "/bkt/key?tagging", errNotImplemented},
		{"PUT", "/bkt/key?tagging", errNotImplemented},
		{"GET", "/bkt/key?torrent", errNotImplemented},
		{"GET", "/bkt/key?versionId=v", errNotImplemented},

		// Go does not parse these; the acl in them must not go unnoticed.
		{"GET", "/bkt/key?acl;x", errInvalidURI},
		{"GET", "/bkt/key?acl=%zz", errInvalidURI},

		{"GET", "/?max-buckets=0", invalidArgument("")},
		{"HEAD", "/", errNotImplemented},
		{"PUT", "/", errNotImplemented},
		{"GET", "//key", errNotImplemented},
		{"GET", "/bkt?encoding-type=x", invalidArgument("")},
		{"GET", "/bkt/?list-type=2&encoding-type=x", invalidArgument("")},
		{"GET", "/bkt/?list-type=2&unknown&encoding-type=x", invalidArgument("")},
		{"GET", "/bkt?list-type=3", errNotImplemented},
		{"GET", "/bkt?uploads&max-uploads=0", invalidArgument("")},
		{"GET", "/bkt?uploads&versions", errNotImplemented},
		{"GET", "/bkt?versions", errNotImplemented},
		{"GET", "/bkt/?versions&list-type=2", errNotImplemented},
		{"GET", "/bkt/?policy=", errNotImplemented},
		{"HEAD", "/bkt?policy", errNotImplemented},
		{"HEAD", "/bkt/key?versionId=v", errNotImplemented},
		{"PUT", "/bkt/key?acl", errNotImplemented},
		{"PUT", "/bkt/key?partNumber=1", errNotImplemented},
		{"PUT", "/bkt/key?x-amz-copy-source=bkt%2Fa", errNotImplemented},
		{"PUT", "/bkt/key?partNumber=1&uploadId=u&tagging", errNotImplemented},
		{"HEAD", "/bkt/key?uploadId=u", errNotImplemented},
		{"GET", "/bkt/key?uploadId=u&versionId=v", errNotImplemented},
		{"GET", "/bkt/key?uploadId=u", ErrNoSuchUpload},
		{"PUT", "/bkt/key?unknown", errNotImplemented},
		{"PUT", "/bkt/key?x-id=UploadPart&tagging", errNotImplemented},
		{"PUT", "/bkt/key?x-amz-checksum-crc32=AAAAAA%3D%3D", errNotImplemented},
		{"PUT", "/B/key", errInvalidBucketName},
		{"POST", "/bkt/key", errNotImplemented},
		{"POST", "/bkt/key?uploads&restore", errNotImplemented},
		{"POST", "/bkt/key?uploadId=u&uploads", errNotImplemented},
		{"DELETE", "/bkt/key?versionId=v", errNotImplemented},
		{"DELETE", "/bkt/key?tagging", errNotImplemented},
		{"DELETE", "/bkt?policy", errNotImplemented},
		{"DELETE", "/bkt/?unknown", errNotImplemented},
		{"DELETE", "/", errNotImplemented},
		{"POST", "/bkt", errNotImplemented},
		{"POST", "/bkt/?delete&tagging", errNotImplemented},
		{"POST", "/bkt/key?delete", errNotImplemented},
		{"PUT", "/bkt?delete", errNotImplemented},
		{"DELETE", "/bkt/key?uploadId=u&tagging", errNotImplemented},
		{"OPTIONS", "/bkt/key", errNotImplemented},
		{"GET", "/B/key?acl", errInvalidBucketName},
	}
	for _, tt := range tests {
		got, code := routeRequest(t, tt.method, tt.uri)
		want := ""
		if tt.err != nil && tt.method == "HEAD" {
			want = http.StatusText(tt.err.Status)
		} else if tt.err != nil {
			want = tt.err.Code
		}
		switch {
		case tt.err == nil:
			if got == nil || got.Op != opGetObject {
				t.Errorf("%s %s: not GetObject, error %q", tt.method, tt.uri, code)
			}
		case got != nil:
			t.Errorf("%s %s: treated as GetObject", tt.method, tt.uri)
		case code != want:
			t.Errorf("%s %s: error %q, want %q", tt.method, tt.uri, code, want)
		}
	}
}
