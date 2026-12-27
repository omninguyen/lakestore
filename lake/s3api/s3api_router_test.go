package main

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func TestParsePath(t *testing.T) {
	longKey := strings.Repeat("k", maxKeyLength)
	tests := []struct {
		uri         string
		bucket, key string
		err         error
	}{
		// URIs as the AWS SDK for Go sends them.
		{uri: "/bkt/a/b.txt?x-id=GetObject", bucket: "bkt", key: "a/b.txt"},
		{uri: "/bkt/a//b?x-id=GetObject", bucket: "bkt", key: "a//b"},
		{uri: "/bkt/a/../b?x-id=GetObject", bucket: "bkt", key: "a/../b"},
		{uri: "/bkt/dir/?x-id=GetObject", bucket: "bkt", key: "dir/"},
		{uri: "/bkt/a%20b%2Bc?x-id=GetObject", bucket: "bkt", key: "a b+c"},
		{uri: "/bkt/%E1%BA%A3nh.png?x-id=GetObject", bucket: "bkt", key: "ảnh.png"},
		{uri: "/bkt//lead?x-id=GetObject", bucket: "bkt", key: "/lead"},

		{uri: "/", bucket: "", key: ""},
		{uri: "/bkt", bucket: "bkt", key: ""},
		{uri: "/bkt/", bucket: "bkt", key: ""},
		{uri: "/bkt/a%2Fb", bucket: "bkt", key: "a/b"},
		{uri: "/bkt/a+b", bucket: "bkt", key: "a+b"},
		{uri: "/bkt/a%3Facl", bucket: "bkt", key: "a?acl"},
		{uri: "/bkt/a%2520b", bucket: "bkt", key: "a%20b"},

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
		{uri: "//key", err: errInvalidBucketName},
		{uri: "/../bkt/key", err: errInvalidBucketName},
	}
	for _, tt := range tests {
		u, err := url.ParseRequestURI(tt.uri) // what net/http uses
		if err != nil {
			t.Fatal(err)
		}
		bucket, key, err := parsePath(u)
		if err != tt.err || bucket != tt.bucket || key != tt.key {
			t.Errorf("parsePath(%.60q) = %q, %.60q, %v; want %q, %.60q, %v", tt.uri, bucket, key, err, tt.bucket, tt.key, tt.err)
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
		op          operation
		err         error
	}{
		{"GET", "/bkt/key", opGetObject, nil},
		{"GET", "/bkt/key?x-id=GetObject", opGetObject, nil},
		{"GET", "/bkt/key?response-content-type=text%2Fplain", opGetObject, nil},
		{"GET", "/bkt/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=0", opGetObject, nil},
		{"GET", "/bkt/key?unknown=1", opGetObject, nil},
		{"GET", "/bkt/key?ACL", opGetObject, nil}, // names are case sensitive
		{"GET", "/bkt/acl", opGetObject, nil},

		{"GET", "/bkt/key?acl", "", errNotImplemented},
		{"GET", "/bkt/key?acl=", "", errNotImplemented},
		{"GET", "/bkt/key?%61cl", "", errNotImplemented},
		{"GET", "/bkt/key?x-id=GetObject&annotation&annotationName=a", "", errNotImplemented},
		{"GET", "/bkt/key?attributes", "", errNotImplemented},
		{"GET", "/bkt/key?legal-hold", "", errNotImplemented},
		{"GET", "/bkt/key?partNumber=1", "", errNotImplemented},
		{"GET", "/bkt/key?retention", "", errNotImplemented},
		{"GET", "/bkt/key?tagging", "", errNotImplemented},
		{"GET", "/bkt/key?torrent", "", errNotImplemented},
		{"GET", "/bkt/key?uploadId=u", "", errNotImplemented},
		{"GET", "/bkt/key?versionId=v", "", errNotImplemented},

		// Go does not parse these; the acl in them must not go unnoticed.
		{"GET", "/bkt/key?acl;x", "", errInvalidURI},
		{"GET", "/bkt/key?acl=%zz", "", errInvalidURI},

		{"GET", "/", "", errNotImplemented},
		{"GET", "/bkt", "", errNotImplemented},
		{"GET", "/bkt/", "", errNotImplemented},
		{"HEAD", "/bkt/key", "", errNotImplemented},
		{"PUT", "/bkt/key", "", errNotImplemented},
		{"POST", "/bkt/key", "", errNotImplemented},
		{"DELETE", "/bkt/key", "", errNotImplemented},
		{"OPTIONS", "/bkt/key", "", errNotImplemented},
		{"PUT", "/B/key", "", errInvalidBucketName},
	}
	for _, tt := range tests {
		u, err := url.ParseRequestURI(tt.uri)
		if err != nil {
			t.Fatal(err)
		}
		r := &s3Request{Request: &http.Request{Method: tt.method, URL: u}}
		if err := r.route(); err != tt.err || r.Op != tt.op {
			t.Errorf("%s %s: op %q, error %v; want %q, %v", tt.method, tt.uri, r.Op, err, tt.op, tt.err)
		}
	}
}
