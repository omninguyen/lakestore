package s3api

import (
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/gorilla/mux"
)

// operation is the name of an S3 API operation, as in the AWS API reference.
type operation string

const (
	opAbortMultipartUpload    operation = "AbortMultipartUpload"
	opCompleteMultipartUpload operation = "CompleteMultipartUpload"
	opCopyObject              operation = "CopyObject"
	opCreateBucket            operation = "CreateBucket"
	opCreateMultipartUpload   operation = "CreateMultipartUpload"
	opCreateNamespace         operation = "CreateNamespace"
	opCreateTable             operation = "CreateTable"
	opCreateTableBucket       operation = "CreateTableBucket"
	opDeleteBucket            operation = "DeleteBucket"
	opDeleteNamespace         operation = "DeleteNamespace"
	opDeleteObject            operation = "DeleteObject"
	opDeleteObjects           operation = "DeleteObjects"
	opDeleteTable             operation = "DeleteTable"
	opDeleteTableBucket       operation = "DeleteTableBucket"
	opGetBucketLocation       operation = "GetBucketLocation"
	opGetNamespace            operation = "GetNamespace"
	opGetObject               operation = "GetObject"
	opGetObjectTagging        operation = "GetObjectTagging"
	opGetTable                operation = "GetTable"
	opGetTableBucket          operation = "GetTableBucket"
	opGetTableLocation        operation = "GetTableMetadataLocation"
	opHeadBucket              operation = "HeadBucket"
	opHeadObject              operation = "HeadObject"
	opListBuckets             operation = "ListBuckets"
	opListMultipartUploads    operation = "ListMultipartUploads"
	opListNamespaces          operation = "ListNamespaces"
	opListObjects             operation = "ListObjects"
	opListObjectsV2           operation = "ListObjectsV2"
	opListParts               operation = "ListParts"
	opListTableBuckets        operation = "ListTableBuckets"
	opListTables              operation = "ListTables"
	opPutObject               operation = "PutObject"
	opRenameTable             operation = "RenameTable"
	opUpdateTableLocation     operation = "UpdateTableMetadataLocation"
	opUploadPart              operation = "UploadPart"
	opUploadPartCopy          operation = "UploadPartCopy"
)

// s3Request is an HTTP request together with what the router found out about
// it. Handlers use Bucket and Key rather than parsing the URL again.
type s3Request struct {
	*http.Request
	ID       string
	Service  string    // that the request is for, as in its signature
	Op       operation // empty if the operation is not implemented
	Bucket   string    // empty if no route matched, or for S3 Tables
	Key      string
	Identity *Identity // nil if authentication is off

	signature  *signatureV4                        // nil if authentication is off
	body       []byte                              // for S3 Tables
	writeError func(http.ResponseWriter, *s3Error) // for S3 Tables
}

// handlerFunc serves one S3 operation. If it returns an error before writing
// to w, the client gets an S3 error response; after that, the connection is
// closed.
type handlerFunc func(w http.ResponseWriter, r *s3Request) error

// readObjectOtherQueries are the query parameters that make a GET or HEAD on an
// object something other than reading its current content: a different operation
// (GetObjectAcl, GetObjectRetention, ...), or a version of the object. They are
// refused, because ignoring them would return the wrong data. Any other
// parameter that is not known is ignored.
var readObjectOtherQueries = []string{
	"acl",
	"annotation",
	"attributes",
	"legal-hold",
	"retention",
	"torrent",
	"versionId",
}

// readBucketOtherQueries are the query parameters that make a GET or HEAD on a
// bucket something other than listing its objects or checking that it exists, as
// in readObjectOtherQueries.
var readBucketOtherQueries = []string{
	"abac",
	"accelerate",
	"acl",
	"analytics",
	"cors",
	"encryption",
	"intelligent-tiering",
	"inventory",
	"lifecycle",
	"logging",
	"metadataConfiguration",
	"metadataTable",
	"metrics",
	"notification",
	"object-lock",
	"ownershipControls",
	"policy",
	"policyStatus",
	"publicAccessBlock",
	"replication",
	"requestPayment",
	"session",
	"tagging",
	"versioning",
	"versions",
	"website",
}

// commonQueries are the query parameters that any request can have.
var commonQueries = []string{
	"x-id",
	"X-Amz-Algorithm",
	"X-Amz-Credential",
	"X-Amz-Date",
	"X-Amz-Expires",
	"X-Amz-Security-Token",
	"X-Amz-Signature",
	"X-Amz-SignedHeaders",
}

// exactQueries matches a write with all these query parameters, and no others
// that make it a different operation (PutBucketPolicy, PutObjectAcl, ...).
// Unlike in reads, a parameter that is not known counts: ignoring it could
// replace an object with a document about it, or a setting that a presigned URL
// has in its query.
func exactQueries(names ...string) mux.MatcherFunc {
	return func(r *http.Request, _ *mux.RouteMatch) bool {
		query := r.URL.Query()
		for _, name := range names {
			if !query.Has(name) {
				return false
			}
		}
		for name := range query {
			if !slices.Contains(names, name) && !slices.Contains(commonQueries, name) {
				return false
			}
		}
		return true
	}
}

// objectPath matches any object key, including one with line breaks.
const objectPath = "/{object:(?s).+}"

// newRouter registers the routes of S3 and S3 Tables. The first match wins, so routes with a
// query or a header must come before the plain route for the same method and
// path.
func (s3a *S3ApiServer) newRouter() *mux.Router {
	notImplemented := s3a.handle("", func(http.ResponseWriter, *s3Request) error {
		return errNotImplemented
	})

	// Without SkipClean, a request for the key "a//b" would be redirected to
	// "a/b", which is a different object in S3.
	router := mux.NewRouter().SkipClean(true)
	router.NotFoundHandler = notImplemented
	router.MethodNotAllowedHandler = notImplemented

	s3a.addTablesRoutes(router.MatcherFunc(forTables).Subrouter())
	router.Methods(http.MethodGet).Path("/").Handler(s3a.handle(opListBuckets, s3a.ListBucketsHandler))
	bucket := router.PathPrefix("/{bucket}").Subrouter()
	for _, name := range readObjectOtherQueries {
		bucket.Methods(http.MethodGet, http.MethodHead).Path(objectPath).Queries(name, "").Handler(notImplemented)
	}
	bucket.Methods(http.MethodGet).Path(objectPath).Queries("uploadId", "").
		Handler(s3a.handle(opListParts, s3a.ListPartsHandler))
	bucket.Methods(http.MethodGet).Path(objectPath).Queries("tagging", "").
		Handler(s3a.handle(opGetObjectTagging, s3a.GetObjectTaggingHandler))
	for _, name := range []string{"uploadId", "tagging"} {
		bucket.Methods(http.MethodHead).Path(objectPath).Queries(name, "").Handler(notImplemented)
	}
	bucket.Methods(http.MethodGet).Path(objectPath).Name(string(opGetObject)).
		Handler(s3a.handle(opGetObject, s3a.GetObjectHandler))
	bucket.Methods(http.MethodHead).Path(objectPath).Name(string(opHeadObject)).
		Handler(s3a.handle(opHeadObject, s3a.HeadObjectHandler))
	for _, path := range []string{"", "/"} {
		for _, name := range readBucketOtherQueries {
			bucket.Methods(http.MethodGet, http.MethodHead).Path(path).Queries(name, "").Handler(notImplemented)
		}
		bucket.Methods(http.MethodHead).Path(path).
			Handler(s3a.handle(opHeadBucket, s3a.HeadBucketHandler))
		bucket.Methods(http.MethodGet).Path(path).Queries("location", "").
			Handler(s3a.handle(opGetBucketLocation, s3a.GetBucketLocationHandler))
		bucket.Methods(http.MethodGet).Path(path).Queries("uploads", "").
			Handler(s3a.handle(opListMultipartUploads, s3a.ListMultipartUploadsHandler))
		bucket.Methods(http.MethodGet).Path(path).Queries("list-type", "2").
			Handler(s3a.handle(opListObjectsV2, s3a.ListObjectsV2Handler))
		bucket.Methods(http.MethodGet).Path(path).Queries("list-type", "").Handler(notImplemented)
		bucket.Methods(http.MethodGet).Path(path).
			Handler(s3a.handle(opListObjects, s3a.ListObjectsHandler))
		bucket.Methods(http.MethodPut).Path(path).MatcherFunc(exactQueries()).
			Handler(s3a.handle(opCreateBucket, s3a.CreateBucketHandler))
		bucket.Methods(http.MethodDelete).Path(path).MatcherFunc(exactQueries()).
			Handler(s3a.handle(opDeleteBucket, s3a.DeleteBucketHandler))
		bucket.Methods(http.MethodPost).Path(path).MatcherFunc(exactQueries("delete")).
			Handler(s3a.handle(opDeleteObjects, s3a.DeleteObjectsHandler))
	}
	copies := bucket.Methods(http.MethodPut).Path(objectPath).Headers("X-Amz-Copy-Source", "").Subrouter()
	copies.MatcherFunc(exactQueries()).Handler(s3a.handle(opCopyObject, s3a.CopyObjectHandler))
	copies.MatcherFunc(exactQueries("partNumber", "uploadId")).Handler(s3a.handle(opUploadPartCopy, s3a.UploadPartCopyHandler))
	for _, route := range []struct {
		method  string
		queries []string
		op      operation
		handler handlerFunc
	}{
		{http.MethodPut, nil, opPutObject, s3a.PutObjectHandler},
		{http.MethodDelete, nil, opDeleteObject, s3a.DeleteObjectHandler},
		{http.MethodPost, []string{"uploads"}, opCreateMultipartUpload, s3a.CreateMultipartUploadHandler},
		{http.MethodPut, []string{"partNumber", "uploadId"}, opUploadPart, s3a.UploadPartHandler},
		{http.MethodPost, []string{"uploadId"}, opCompleteMultipartUpload, s3a.CompleteMultipartUploadHandler},
		{http.MethodDelete, []string{"uploadId"}, opAbortMultipartUpload, s3a.AbortMultipartUploadHandler},
	} {
		bucket.Methods(route.method).Path(objectPath).MatcherFunc(exactQueries(route.queries...)).
			Handler(s3a.handle(route.op, route.handler))
	}
	return router
}

// validate checks the parts of the URL that the route patterns do not.
func (r *s3Request) validate() error {
	// Authentication and handlers read the query with URL.Query, which
	// silently drops parameters it cannot parse.
	if _, err := url.ParseQuery(r.URL.RawQuery); err != nil {
		return errInvalidURI
	}
	if r.Bucket == "" {
		return nil
	}
	if !validBucketName(r.Bucket) {
		return errInvalidBucketName
	}
	return checkKey(r.Key)
}

var (
	bucketNameFormat = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	ipAddressFormat  = regexp.MustCompile(`^[0-9]+(\.[0-9]+){3}$`)
)

// validBucketName checks the format of a general purpose bucket name. See
// reservedBucketName for the names that only cannot be created.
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
