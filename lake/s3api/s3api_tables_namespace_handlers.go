package s3api

import (
	"regexp"
	"strings"
	"time"
)

// namespaceSummary is what GetNamespace and ListNamespaces say. A namespace has
// only one level.
type namespaceSummary struct {
	CreatedAt      string    `json:"createdAt"`
	CreatedBy      string    `json:"createdBy"`
	Namespace      [1]string `json:"namespace"`
	NamespaceID    string    `json:"namespaceId"`
	OwnerAccountID string    `json:"ownerAccountId"`
	TableBucketID  string    `json:"tableBucketId"`
}

func (s3a *S3ApiServer) namespaceSummary(bucket *TableBucketMetadata, namespace *NamespaceMetadata) namespaceSummary {
	return namespaceSummary{
		CreatedAt:      formatTime(namespace.Created),
		CreatedBy:      s3a.accountID,
		Namespace:      [1]string{namespace.Name},
		NamespaceID:    namespace.ID,
		OwnerAccountID: s3a.accountID,
		TableBucketID:  bucket.ID,
	}
}

// CreateNamespaceHandler serves CreateNamespace.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_CreateNamespace.html
func (s3a *S3ApiServer) CreateNamespaceHandler(r *s3Request) (any, error) {
	bucket, err := s3a.parseTableBucketARN(r.pathValue("tableBucketARN"))
	if err != nil {
		return nil, err
	}
	var request struct {
		Namespace []string `json:"namespace"`
	}
	if err := r.parseBody(&request); err != nil {
		return nil, err
	}
	name, err := newNamespaceName(request.Namespace)
	if err != nil {
		return nil, err
	}
	namespace := &NamespaceMetadata{Name: name, ID: newUUID(), Created: time.Now().UTC()}
	if err := s3a.metadata.CreateNamespace(r.Context(), bucket, namespace); err != nil {
		return nil, err
	}
	return struct {
		Namespace      [1]string `json:"namespace"`
		TableBucketARN string    `json:"tableBucketARN"`
	}{[1]string{namespace.Name}, s3a.tableBucketARN(bucket)}, nil
}

// GetNamespaceHandler serves GetNamespace.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_GetNamespace.html
func (s3a *S3ApiServer) GetNamespaceHandler(r *s3Request) (any, error) {
	bucketName, name, err := s3a.namespaceInPath(r)
	if err != nil {
		return nil, err
	}
	bucket, err := s3a.metadata.GetTableBucket(r.Context(), bucketName)
	if err != nil {
		return nil, err
	}
	namespace, err := s3a.metadata.GetNamespace(r.Context(), bucketName, name)
	if err != nil {
		return nil, err
	}
	return s3a.namespaceSummary(bucket, namespace), nil
}

// ListNamespacesHandler serves ListNamespaces.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_ListNamespaces.html
func (s3a *S3ApiServer) ListNamespacesHandler(r *s3Request) (any, error) {
	name, err := s3a.parseTableBucketARN(r.pathValue("tableBucketARN"))
	if err != nil {
		return nil, err
	}
	query, err := r.tablesQuery("maxNamespaces")
	if err != nil {
		return nil, err
	}
	bucket, err := s3a.metadata.GetTableBucket(r.Context(), name)
	if err != nil {
		return nil, err
	}
	namespaces, err := s3a.metadata.ListNamespaces(r.Context(), name, query.Prefix, query.After, query.Limit+1)
	if err != nil {
		return nil, err
	}
	namespaces, token := page(namespaces, query.Limit, func(last *NamespaceMetadata) string { return last.Name })
	result := struct {
		ContinuationToken string             `json:"continuationToken,omitempty"`
		Namespaces        []namespaceSummary `json:"namespaces"`
	}{token, make([]namespaceSummary, len(namespaces))}
	for i, namespace := range namespaces {
		result.Namespaces[i] = s3a.namespaceSummary(bucket, namespace)
	}
	return result, nil
}

// DeleteNamespaceHandler serves DeleteNamespace.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_DeleteNamespace.html
func (s3a *S3ApiServer) DeleteNamespaceHandler(r *s3Request) (any, error) {
	bucket, name, err := s3a.namespaceInPath(r)
	if err != nil {
		return nil, err
	}
	return nil, s3a.metadata.DeleteNamespace(r.Context(), bucket, name)
}

// namespaceInPath returns the names of the table bucket and the namespace in the
// path of a request.
func (s3a *S3ApiServer) namespaceInPath(r *s3Request) (bucket, namespace string, err error) {
	if bucket, err = s3a.parseTableBucketARN(r.pathValue("tableBucketARN")); err != nil {
		return "", "", err
	}
	namespace = r.pathValue("namespace")
	if !tableNameFormat.MatchString(namespace) {
		return "", "", errInvalidNamespace
	}
	return bucket, namespace, nil
}

// tableNameFormat is that of the names of tables and namespaces.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-buckets-naming.html
var tableNameFormat = regexp.MustCompile(`^[a-z0-9][a-z0-9_]{0,254}$`)

var (
	errInvalidNamespace = badRequest("The specified namespace name is not valid.")
	errNamespaceLevels  = badRequest("A namespace must have exactly one level.")
)

// newNamespaceName returns the name of a new namespace with these levels.
func newNamespaceName(levels []string) (string, error) {
	if len(levels) != 1 {
		return "", errNamespaceLevels
	}
	return levels[0], checkNamespace(levels[0])
}

// checkNamespace checks the name of a new namespace.
func checkNamespace(name string) error {
	if !tableNameFormat.MatchString(name) || strings.HasPrefix(name, "aws") {
		return errInvalidNamespace
	}
	return nil
}
