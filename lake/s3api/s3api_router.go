package main

import (
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"
)

// operation is the name of an S3 API operation, as in the AWS API reference.
type operation string

const opGetObject operation = "GetObject"

// s3Request is an HTTP request together with what the router found out about
// it. Handlers use Bucket and Key rather than parsing the URL again.
type s3Request struct {
	*http.Request
	ID     string
	Op     operation
	Bucket string
	Key    string
}

// handlerFunc serves one S3 operation. If it returns an error before writing
// to w, the client gets an S3 error response; after that, the connection is
// closed.
type handlerFunc func(w http.ResponseWriter, r *s3Request) error

// getObjectOtherQueries are the query parameters that make a GET on an object
// something other than reading its current content: a different operation
// (GetObjectAcl, ListParts, ...), or a version or part of the object. They are
// refused, because ignoring them would return the wrong data. GetObject
// ignores any other parameter it does not know.
var getObjectOtherQueries = []string{
	"acl",
	"annotation",
	"attributes",
	"legal-hold",
	"partNumber",
	"retention",
	"tagging",
	"torrent",
	"uploadId",
	"versionId",
}

// route sets the bucket, key and operation of the request.
//
// http.ServeMux is not used because it cleans paths: it redirects the key
// "a//b" to "a/b", which is a different object in S3.
func (r *s3Request) route() error {
	var err error
	if r.Bucket, r.Key, err = parsePath(r.URL); err != nil {
		return err
	}
	// URL.Query drops parameters it cannot parse. One of them could be in
	// getObjectOtherQueries, so refuse the request instead.
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return errInvalidURI
	}
	if r.Method != http.MethodGet || r.Key == "" {
		return errNotImplemented
	}
	for _, name := range getObjectOtherQueries {
		if query.Has(name) {
			return errNotImplemented
		}
	}
	r.Op = opGetObject
	return nil
}

// parsePath splits a path-style URL, /bucket/key, and checks both names. The
// key is empty if the URL names only a bucket, and both are empty for "/".
func parsePath(u *url.URL) (bucket, key string, err error) {
	// Split before decoding, so that an encoded slash in the first segment
	// does not end the bucket name.
	path, ok := strings.CutPrefix(u.EscapedPath(), "/")
	if !ok {
		return "", "", errInvalidURI
	}
	if path == "" {
		return "", "", nil
	}
	rawBucket, rawKey, _ := strings.Cut(path, "/")
	if bucket, err = url.PathUnescape(rawBucket); err != nil {
		return "", "", errInvalidURI
	}
	if key, err = url.PathUnescape(rawKey); err != nil {
		return "", "", errInvalidURI
	}
	if !validBucketName(bucket) {
		return "", "", errInvalidBucketName
	}
	if err := checkKey(key); err != nil {
		return "", "", err
	}
	return bucket, key, nil
}

var (
	bucketNameFormat = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	ipAddressFormat  = regexp.MustCompile(`^[0-9]+(\.[0-9]+){3}$`)
)

// validBucketName checks the format of a general purpose bucket name. The
// prefixes and suffixes that AWS reserves only matter when creating a bucket.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
func validBucketName(name string) bool {
	return bucketNameFormat.MatchString(name) &&
		!strings.Contains(name, "..") &&
		!ipAddressFormat.MatchString(name)
}

const maxKeyLength = 1024 // bytes of UTF-8

// checkKey checks an object key against the S3 rules.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
func checkKey(key string) error {
	if len(key) > maxKeyLength {
		return errKeyTooLong
	}
	if !utf8.ValidString(key) {
		return errInvalidURI
	}
	// Reading left to right, ".." segments must never outnumber the normal
	// ones. AWS does not say how "." and empty segments count; they do not
	// change the depth of a path, so they are skipped.
	depth := 0
	for segment := range strings.SplitSeq(key, "/") {
		switch segment {
		case "", ".":
		case "..":
			if depth--; depth < 0 {
				return errInvalidURI
			}
		default:
			depth++
		}
	}
	return nil
}
