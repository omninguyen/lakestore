package s3api

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	tablesOwnerType = "customer" // "aws" is for table buckets that AWS services create
	maxListedTables = 1000       // and as many table buckets or namespaces
)

// tableBucketSummary is what GetTableBucket and ListTableBuckets say.
type tableBucketSummary struct {
	ARN            string `json:"arn"`
	CreatedAt      string `json:"createdAt"`
	Name           string `json:"name"`
	OwnerAccountID string `json:"ownerAccountId"`
	TableBucketID  string `json:"tableBucketId"`
	Type           string `json:"type"`
}

func (s3a *S3ApiServer) tableBucketSummary(bucket *TableBucketMetadata) tableBucketSummary {
	return tableBucketSummary{
		ARN:            s3a.tableBucketARN(bucket.Name),
		CreatedAt:      formatTime(bucket.Created),
		Name:           bucket.Name,
		OwnerAccountID: s3a.accountID,
		TableBucketID:  bucket.ID,
		Type:           tablesOwnerType,
	}
}

// tablesSettings are the settings that a new table bucket or table can have. Only
// the defaults are supported.
type tablesSettings struct {
	EncryptionConfiguration   json.RawMessage `json:"encryptionConfiguration"`
	StorageClassConfiguration struct {
		StorageClass string `json:"storageClass"`
	} `json:"storageClassConfiguration"`
	Tags map[string]string `json:"tags"`
}

func (s *tablesSettings) check() error {
	if isSet(s.EncryptionConfiguration) {
		return badRequest("encryptionConfiguration is not supported.")
	}
	if class := s.StorageClassConfiguration.StorageClass; class != "" && class != "STANDARD" {
		return badRequest("The storage class " + class + " is not supported.")
	}
	if len(s.Tags) > 0 {
		return badRequest("tags are not supported.")
	}
	return nil
}

// isSet reports whether a field was in a JSON document.
func isSet(field json.RawMessage) bool {
	return len(field) > 0 && string(field) != "null"
}

// CreateTableBucketHandler serves CreateTableBucket.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_CreateTableBucket.html
func (s3a *S3ApiServer) CreateTableBucketHandler(r *s3Request) (any, error) {
	var request struct {
		Name string `json:"name"`
		tablesSettings
	}
	if err := r.parseBody(&request); err != nil {
		return nil, err
	}
	if err := request.check(); err != nil {
		return nil, err
	}
	bucket := &TableBucketMetadata{Name: request.Name, ID: newUUID(), Created: time.Now().UTC()}
	if err := checkTableBucketName(bucket.Name); err != nil {
		return nil, err
	}
	if err := s3a.metadata.CreateTableBucket(r.Context(), bucket); err != nil {
		return nil, err
	}
	return struct {
		ARN string `json:"arn"`
	}{s3a.tableBucketARN(bucket.Name)}, nil
}

// GetTableBucketHandler serves GetTableBucket.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_GetTableBucket.html
func (s3a *S3ApiServer) GetTableBucketHandler(r *s3Request) (any, error) {
	name, err := s3a.parseTableBucketARN(r.pathValue("tableBucketARN"))
	if err != nil {
		return nil, err
	}
	bucket, err := s3a.metadata.GetTableBucket(r.Context(), name)
	if err != nil {
		return nil, err
	}
	return s3a.tableBucketSummary(bucket), nil
}

// ListTableBucketsHandler serves ListTableBuckets.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_ListTableBuckets.html
func (s3a *S3ApiServer) ListTableBucketsHandler(r *s3Request) (any, error) {
	query, err := r.tablesQuery("maxBuckets")
	if err != nil {
		return nil, err
	}
	var buckets []*TableBucketMetadata
	switch r.URL.Query().Get("type") {
	case "", tablesOwnerType:
		buckets, err = s3a.metadata.ListTableBuckets(r.Context(), query.Prefix, query.After, query.Limit+1)
	case "aws": // there are none
	default:
		err = badRequest("type must be customer or aws.")
	}
	if err != nil {
		return nil, err
	}
	buckets, token := page(buckets, query.Limit, func(last *TableBucketMetadata) string { return last.Name })
	result := struct {
		ContinuationToken string               `json:"continuationToken,omitempty"`
		TableBuckets      []tableBucketSummary `json:"tableBuckets"`
	}{token, make([]tableBucketSummary, len(buckets))}
	for i, bucket := range buckets {
		result.TableBuckets[i] = s3a.tableBucketSummary(bucket)
	}
	return result, nil
}

// tablesQuery returns what the query of a list request selects. The parameter
// with the maximum size of a page has another name in each of them.
func (r *s3Request) tablesQuery(maxName string) (ListQuery, error) {
	query := r.URL.Query()
	limit, err := r.queryNumber(maxName, maxListedTables)
	if err != nil || limit < 1 || limit > maxListedTables {
		return ListQuery{}, badRequest(maxName + " must be an integer between 1 and 1000.")
	}
	selected := ListQuery{Prefix: query.Get("prefix"), Limit: limit}
	if !utf8.ValidString(selected.Prefix) {
		return ListQuery{}, badRequest("prefix is not valid.")
	}
	if token := query.Get("continuationToken"); token != "" {
		selected.After, err = parseContinuationToken(token)
	}
	return selected, err
}

// page returns the first limit items of a list, and the token to continue with
// if there are more. The name of an item is what the list is sorted by.
func page[T any](list []T, limit int, name func(T) string) ([]T, string) {
	if len(list) <= limit {
		return list, ""
	}
	return list[:limit], continuationToken(name(list[limit-1]))
}

// DeleteTableBucketHandler serves DeleteTableBucket.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_DeleteTableBucket.html
func (s3a *S3ApiServer) DeleteTableBucketHandler(r *s3Request) (any, error) {
	name, err := s3a.parseTableBucketARN(r.pathValue("tableBucketARN"))
	if err != nil {
		return nil, err
	}
	return nil, s3a.metadata.DeleteTableBucket(r.Context(), name)
}

var tableBucketNameFormat = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// checkTableBucketName checks the name of a new table bucket.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-buckets-naming.html
func checkTableBucketName(name string) error {
	valid := tableBucketNameFormat.MatchString(name)
	for _, prefix := range []string{"xn--", "sthree-", "amzn-s3-demo-", "aws"} {
		valid = valid && !strings.HasPrefix(name, prefix)
	}
	for _, suffix := range []string{"-s3alias", "--ol-s3", "--x-s3", "--table-s3"} {
		valid = valid && !strings.HasSuffix(name, suffix)
	}
	if !valid {
		return badRequest("The specified bucket name is not valid.")
	}
	return nil
}
