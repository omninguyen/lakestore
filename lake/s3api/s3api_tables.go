package s3api

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/gorilla/mux"
)

// S3 Tables has an API of its own, with JSON instead of XML. Its requests come to
// the same port as those of S3.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_Operations_Amazon_S3_Tables.html

// The services that clients sign requests for.
const (
	s3Service     = "s3"
	tablesService = "s3tables"
)

// forTables matches requests that are signed for S3 Tables. Their paths do not
// tell, because a bucket of S3 can have the name "buckets".
func forTables(r *http.Request, _ *mux.RouteMatch) bool {
	_, credential, _ := strings.Cut(r.Header.Get("Authorization"), "Credential=")
	credential, _, _ = strings.Cut(credential, ",")
	scope := strings.Split(credential, "/")
	return len(scope) == 5 && scope[3] == tablesService
}

// addTablesRoutes registers the routes of S3 Tables.
func (s3a *S3ApiServer) addTablesRoutes(router *mux.Router) {
	notImplemented := s3a.handleTables("", func(*s3Request) (any, error) {
		return nil, errTablesNotImplemented
	})
	router.NotFoundHandler = notImplemented
	router.MethodNotAllowedHandler = notImplemented
	router.UseEncodedPath() // ARNs in it have slashes

	for _, route := range []struct {
		method, path string
		op           operation
		handler      tablesHandlerFunc
	}{
		{http.MethodPut, "/buckets", opCreateTableBucket, s3a.CreateTableBucketHandler},
		{http.MethodGet, "/buckets", opListTableBuckets, s3a.ListTableBucketsHandler},
		{http.MethodGet, "/buckets/{tableBucketARN}", opGetTableBucket, s3a.GetTableBucketHandler},
		{http.MethodDelete, "/buckets/{tableBucketARN}", opDeleteTableBucket, s3a.DeleteTableBucketHandler},
		{http.MethodPut, "/namespaces/{tableBucketARN}", opCreateNamespace, s3a.CreateNamespaceHandler},
		{http.MethodGet, "/namespaces/{tableBucketARN}", opListNamespaces, s3a.ListNamespacesHandler},
		{http.MethodGet, "/namespaces/{tableBucketARN}/{namespace}", opGetNamespace, s3a.GetNamespaceHandler},
		{http.MethodDelete, "/namespaces/{tableBucketARN}/{namespace}", opDeleteNamespace, s3a.DeleteNamespaceHandler},
		{http.MethodPut, "/tables/{tableBucketARN}/{namespace}", opCreateTable, s3a.CreateTableHandler},
		{http.MethodGet, "/tables/{tableBucketARN}", opListTables, s3a.ListTablesHandler},
		{http.MethodGet, "/get-table", opGetTable, s3a.GetTableHandler},
		{http.MethodDelete, "/tables/{tableBucketARN}/{namespace}/{name}", opDeleteTable, s3a.DeleteTableHandler},
		{http.MethodPut, "/tables/{tableBucketARN}/{namespace}/{name}/rename", opRenameTable, s3a.RenameTableHandler},
		{http.MethodGet, "/tables/{tableBucketARN}/{namespace}/{name}/metadata-location", opGetTableLocation, s3a.GetTableMetadataLocationHandler},
		{http.MethodPut, "/tables/{tableBucketARN}/{namespace}/{name}/metadata-location", opUpdateTableLocation, s3a.UpdateTableMetadataLocationHandler},
	} {
		router.Methods(route.method).Path(route.path).Handler(s3a.handleTables(route.op, route.handler))
	}
	s3a.addIcebergRoutes(router.PathPrefix("/iceberg").Subrouter())
}

// tablesHandlerFunc handles a request of S3 Tables. The result is sent as JSON,
// unless it is nil.
type tablesHandlerFunc func(r *s3Request) (any, error)

func (s3a *S3ApiServer) handleTables(op operation, h tablesHandlerFunc) http.Handler {
	return s3a.handleJSON(op, h, writeTablesError)
}

func (s3a *S3ApiServer) handleIceberg(op operation, h tablesHandlerFunc) http.Handler {
	return s3a.handleJSON(op, h, writeIcebergError)
}

func (s3a *S3ApiServer) handleJSON(op operation, h tablesHandlerFunc, writeError func(http.ResponseWriter, *s3Error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := &s3Request{Request: r, ID: newRequestID(), Service: tablesService, Op: op, writeError: writeError}
		w.Header().Set("x-amzn-requestid", request.ID) // where clients of S3 do not look
		s3a.serve(w, request, func(w http.ResponseWriter, r *s3Request) error {
			result, err := h(r)
			if err != nil {
				return err
			}
			if result == nil {
				w.WriteHeader(http.StatusNoContent)
				return nil
			}
			writeJSON(w, http.StatusOK, result)
			return nil
		})
	})
}

const maxTablesBody = 1 << 20

// readTablesBody sets r.body. This comes before authentication, because a
// signature for S3 Tables needs the body.
func (r *s3Request) readTablesBody(w http.ResponseWriter) error {
	body, err := r.verifiedBody(w)
	if err != nil {
		return err
	}
	r.body, err = io.ReadAll(io.LimitReader(body, maxTablesBody+1))
	if err == nil && len(r.body) > maxTablesBody {
		return badRequest("The request body is too large.")
	}
	return err
}

// payloadHash returns what the signature has for the request body. Only S3 wants it
// in a header.
func (r *s3Request) payloadHash() string {
	header := r.Header.Get("X-Amz-Content-Sha256")
	if r.Service == s3Service || header == unsignedPayload {
		return header
	}
	sum := sha256.Sum256(r.body)
	return hex.EncodeToString(sum[:])
}

// parseBody parses the JSON document in the request body. It refuses fields that
// the document does not have, because clients expect them to have an effect.
func (r *s3Request) parseBody(document any) error {
	dec := json.NewDecoder(bytes.NewReader(r.body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(document); err != nil {
		return badRequest("The request body is not valid: " + err.Error())
	}
	return nil
}

// pathValue returns the decoded value of a variable in the path of a route.
func (r *s3Request) pathValue(name string) string {
	value, _ := url.PathUnescape(mux.Vars(r.Request)[name]) // the server has checked it
	return value
}

// The errors of S3 Tables, which have the name of an exception as their code.
var (
	ErrTableBucketExists    = conflict("The bucket that you tried to create already exists, and you own it.")
	ErrNoSuchTableBucket    = notFound("The specified bucket does not exist.")
	ErrTableBucketNotEmpty  = conflict("The bucket that you tried to delete is not empty.")
	ErrNamespaceExists      = conflict("A namespace with an identical name already exists in the bucket.")
	ErrNoSuchNamespace      = notFound("The specified namespace does not exist.")
	ErrNamespaceNotEmpty    = conflict("The specified namespace is not empty.")
	ErrTableExists          = conflict("A table with an identical name already exists in the namespace.")
	ErrNoSuchTable          = notFound("The specified table does not exist.")
	errVersionToken         = conflict("Provided version token does not match the table version token.")
	errTablesNotImplemented = &s3Error{"NotImplementedException", "This operation of S3 Tables is not implemented.", http.StatusNotImplemented}
)

func badRequest(message string) *s3Error {
	return &s3Error{"BadRequestException", message, http.StatusBadRequest}
}

func conflict(message string) *s3Error {
	return &s3Error{"ConflictException", message, http.StatusConflict}
}

func notFound(message string) *s3Error {
	return &s3Error{"NotFoundException", message, http.StatusNotFound}
}

// writeTablesError sends an error in the way of S3 Tables.
func writeTablesError(w http.ResponseWriter, e *s3Error) {
	code := e.Code
	if !strings.HasSuffix(code, "Exception") { // an error of S3, as from authentication
		switch e.Status {
		case http.StatusBadRequest:
			code = "BadRequestException"
		case http.StatusForbidden:
			code = "ForbiddenException"
		default:
			code, e = "InternalServerErrorException", errInternalError
		}
	}
	w.Header().Set("x-amzn-errortype", code)
	writeJSON(w, e.Status, struct {
		Message string `json:"message"`
	}{e.Message})
}

// writeJSON sends a JSON document.
func writeJSON(w http.ResponseWriter, status int, document any) {
	body, err := json.Marshal(document)
	if err != nil {
		panic(err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	w.Write(body)
}

const defaultAccountID = "000000000000"

var (
	accountIDFormat      = regexp.MustCompile(`^[0-9]{12}$`)
	tableARNFormat       = regexp.MustCompile(`^(.*)/table/([a-zA-Z0-9_-]{1,255})$`)
	tableBucketARNFormat = regexp.MustCompile(`^arn:aws[-a-z0-9]*:[a-z0-9]+:[-a-z0-9]*:[0-9]{12}:bucket/[a-z0-9_-]{3,63}$`)
)

func (s3a *S3ApiServer) tableBucketARN(name string) string {
	return "arn:aws:s3tables:" + s3a.region + ":" + s3a.accountID + ":bucket/" + name
}

// parseTableBucketARN returns the name of the table bucket with this ARN.
func (s3a *S3ApiServer) parseTableBucketARN(arn string) (name string, err error) {
	if !tableBucketARNFormat.MatchString(arn) {
		return "", badRequest("The specified table bucket ARN is not valid.")
	}
	name, ok := strings.CutPrefix(arn, s3a.tableBucketARN(""))
	if !ok { // it belongs to another account or region
		return "", ErrNoSuchTableBucket
	}
	return name, nil
}

func (s3a *S3ApiServer) tableARN(bucket, id string) string {
	return s3a.tableBucketARN(bucket) + "/table/" + id
}

// parseTableARN returns the name of the table bucket and the ID of the table with
// this ARN.
func (s3a *S3ApiServer) parseTableARN(arn string) (bucket, id string, err error) {
	parts := tableARNFormat.FindStringSubmatch(arn)
	if parts == nil {
		return "", "", badRequest("The specified table ARN is not valid.")
	}
	bucket, err = s3a.parseTableBucketARN(parts[1])
	return bucket, parts[2], err
}

// newUUID returns a random UUID.
func newUUID() string {
	var b [16]byte
	rand.Read(b[:]) // never fails
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
