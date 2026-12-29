package s3api

import (
	"encoding/json"
	"net/http"

	"github.com/gorilla/mux"
)

// S3 Tables also has the REST API that Iceberg defines for catalogs, for clients
// that know Iceberg but not AWS. Both see the same table buckets, namespaces and
// tables, and requests for both are signed for the same service.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html
// https://iceberg.apache.org/rest-catalog-spec/

// addIcebergRoutes registers the routes of the Iceberg REST catalog. The prefix in
// them is the ARN of a table bucket.
func (s3a *S3ApiServer) addIcebergRoutes(router *mux.Router) {
	notImplemented := s3a.handleIceberg("", func(*s3Request) (any, error) {
		return nil, errTablesNotImplemented
	})
	router.NotFoundHandler = notImplemented
	router.MethodNotAllowedHandler = notImplemented

	var endpoints []string
	for _, route := range []struct {
		method, path string
		op           operation // that of S3 Tables which does the same
		handler      tablesHandlerFunc
	}{
		{http.MethodGet, "/v1/{prefix}/namespaces", opListNamespaces, s3a.IcebergListNamespacesHandler},
		{http.MethodPost, "/v1/{prefix}/namespaces", opCreateNamespace, s3a.IcebergCreateNamespaceHandler},
		{http.MethodGet, "/v1/{prefix}/namespaces/{namespace}", opGetNamespace, s3a.IcebergLoadNamespaceHandler},
		{http.MethodHead, "/v1/{prefix}/namespaces/{namespace}", opGetNamespace, s3a.IcebergNamespaceExistsHandler},
		{http.MethodDelete, "/v1/{prefix}/namespaces/{namespace}", opDeleteNamespace, s3a.IcebergDropNamespaceHandler},
		{http.MethodGet, "/v1/{prefix}/namespaces/{namespace}/tables", opListTables, s3a.IcebergListTablesHandler},
		{http.MethodPost, "/v1/{prefix}/namespaces/{namespace}/tables", opCreateTable, s3a.IcebergCreateTableHandler},
		{http.MethodGet, "/v1/{prefix}/namespaces/{namespace}/tables/{table}", opGetTable, s3a.IcebergLoadTableHandler},
		{http.MethodPost, "/v1/{prefix}/namespaces/{namespace}/tables/{table}", opUpdateTableLocation, s3a.IcebergUpdateTableHandler},
		{http.MethodHead, "/v1/{prefix}/namespaces/{namespace}/tables/{table}", opGetTable, s3a.IcebergTableExistsHandler},
		{http.MethodDelete, "/v1/{prefix}/namespaces/{namespace}/tables/{table}", opDeleteTable, s3a.IcebergDropTableHandler},
		{http.MethodPost, "/v1/{prefix}/tables/rename", opRenameTable, s3a.IcebergRenameTableHandler},
	} {
		router.Methods(route.method).Path(route.path).Handler(s3a.handleIceberg(route.op, route.handler))
		endpoints = append(endpoints, route.method+" "+route.path)
	}
	router.Methods(http.MethodGet).Path("/v1/config").Handler(s3a.handleIceberg(opGetTableBucket, func(r *s3Request) (any, error) {
		return s3a.icebergConfig(r, endpoints)
	}))
}

// icebergConfig serves getConfig, the first request of a client. The table bucket
// that it names as its warehouse becomes the prefix of its other requests.
func (s3a *S3ApiServer) icebergConfig(r *s3Request, endpoints []string) (any, error) {
	name, err := s3a.parseTableBucketARN(r.URL.Query().Get("warehouse"))
	if err != nil {
		return nil, err
	}
	if _, err := s3a.metadata.GetTableBucket(r.Context(), name); err != nil {
		return nil, err
	}
	return struct {
		Defaults  map[string]string `json:"defaults"`
		Overrides map[string]string `json:"overrides"`
		Endpoints []string          `json:"endpoints"`
	}{
		Defaults:  map[string]string{},
		Overrides: map[string]string{"prefix": uriEncode(s3a.tableBucketARN(name), false)},
		Endpoints: endpoints,
	}, nil
}

// parseIcebergBody parses the JSON document in the request body. Unlike parseBody,
// it ignores fields that are not known: clients send those of newer versions of
// the specification, too.
func (r *s3Request) parseIcebergBody(document any) error {
	if err := json.Unmarshal(r.body, document); err != nil {
		return badRequest("The request body is not valid: " + err.Error())
	}
	return nil
}

// icebergNamespace returns the names of the table bucket and the namespace in the
// path of a request. Clients ask whether something exists before they create it,
// so a name that is not valid is one that does not exist.
func (s3a *S3ApiServer) icebergNamespace(r *s3Request) (bucket, namespace string, err error) {
	if bucket, err = s3a.parseTableBucketARN(r.pathValue("prefix")); err != nil {
		return "", "", err
	}
	if namespace = r.pathValue("namespace"); !tableNameFormat.MatchString(namespace) {
		return "", "", ErrNoSuchNamespace
	}
	return bucket, namespace, nil
}

// icebergList returns the page that a list request asks for, and the token for the
// next one. The function list returns items that sort after a name, and name that
// of an item.
//
// Only clients that send a token, which is empty at first, know of pages. Others
// get everything at once.
func icebergList[T any](r *s3Request, list func(after string, limit int) ([]T, error), name func(T) string) ([]T, string, error) {
	size, err := r.queryNumber("pageSize", maxListedTables)
	if err != nil || size < 1 {
		return nil, "", badRequest("pageSize must be a positive integer.")
	}
	size = min(size, maxListedTables)
	after := ""
	if token := r.URL.Query().Get("pageToken"); token != "" {
		if after, err = parseContinuationToken(token); err != nil {
			return nil, "", err
		}
	}
	var all []T
	for {
		items, err := list(after, size+1)
		if err != nil {
			return nil, "", err
		}
		items, token := page(items, size, name)
		all = append(all, items...)
		if token == "" || r.URL.Query().Has("pageToken") {
			return all, token, nil
		}
		after = name(items[len(items)-1])
	}
}

// writeIcebergError sends an error in the way of the Iceberg REST catalog. Clients
// tell errors with the same status apart by their type.
func writeIcebergError(w http.ResponseWriter, e *s3Error) {
	var kind string
	switch e {
	case ErrNoSuchTableBucket:
		kind = "NoSuchWarehouseException"
	case ErrNoSuchNamespace:
		kind = "NoSuchNamespaceException"
	case ErrNoSuchTable:
		kind = "NoSuchTableException"
	case ErrNamespaceExists, ErrTableExists:
		kind = "AlreadyExistsException"
	case ErrNamespaceNotEmpty:
		kind = "NamespaceNotEmptyException"
	case errCommitStateUnknown:
		kind = "CommitStateUnknownException"
	default:
		switch e.Status {
		case http.StatusBadRequest:
			kind = "BadRequestException"
		case http.StatusForbidden:
			kind = "ForbiddenException"
		case http.StatusConflict:
			kind = "CommitFailedException"
		case http.StatusNotImplemented:
			kind = "UnsupportedOperationException"
		case http.StatusServiceUnavailable:
			kind = "ServiceUnavailableException"
		default:
			kind, e = "InternalServerError", errInternalError
		}
	}
	type description struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    int    `json:"code"`
	}
	writeJSON(w, e.Status, struct {
		Error description `json:"error"`
	}{description{e.Message, kind, e.Status}})
}
