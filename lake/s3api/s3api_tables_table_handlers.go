package s3api

import (
	"crypto/rand"
	"encoding/json"
	"strings"
	"time"
)

const tableFormat = "ICEBERG" // the only one that S3 has

// CreateTableHandler serves CreateTable. The table gets a bucket for its files,
// where clients read and write them with the API of S3.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_CreateTable.html
func (s3a *S3ApiServer) CreateTableHandler(r *s3Request) (any, error) {
	bucket, namespace, err := s3a.namespaceInPath(r)
	if err != nil {
		return nil, err
	}
	var request struct {
		Name     string          `json:"name"`
		Format   string          `json:"format"`
		Metadata json.RawMessage `json:"metadata"`
		tablesSettings
	}
	if err := r.parseBody(&request); err != nil {
		return nil, err
	}
	if err := request.check(); err != nil {
		return nil, err
	}
	if request.Format != tableFormat {
		return nil, badRequest("The format of a table must be " + tableFormat + ".")
	}
	if isSet(request.Metadata) {
		return nil, badRequest("metadata is not supported: create the table without it, write a metadata file, and set its location.")
	}
	if !tableNameFormat.MatchString(request.Name) {
		return nil, errInvalidTable
	}
	now := time.Now().UTC()
	table := &TableMetadata{
		Namespace:    namespace,
		Name:         request.Name,
		ID:           newUUID(),
		Created:      now,
		Modified:     now,
		VersionToken: newVersionToken(),
		Bucket:       newUUID() + tableStorageSuffix,
	}
	if err := s3a.metadata.CreateTable(r.Context(), bucket, table); err != nil {
		return nil, err
	}
	return struct {
		TableARN     string `json:"tableARN"`
		VersionToken string `json:"versionToken"`
	}{s3a.tableARN(bucket, table.ID), table.VersionToken}, nil
}

func newVersionToken() string { return strings.ToLower(rand.Text()) }

// tableDescription is what GetTable says.
type tableDescription struct {
	tableSummary
	CreatedBy         string `json:"createdBy"`
	Format            string `json:"format"`
	ModifiedBy        string `json:"modifiedBy"`
	OwnerAccountID    string `json:"ownerAccountId"`
	VersionToken      string `json:"versionToken"`
	WarehouseLocation string `json:"warehouseLocation"`
}

// tableSummary is what ListTables says about a table.
type tableSummary struct {
	CreatedAt     string    `json:"createdAt"`
	ModifiedAt    string    `json:"modifiedAt"`
	Name          string    `json:"name"`
	Namespace     [1]string `json:"namespace"`
	NamespaceID   string    `json:"namespaceId"`
	TableARN      string    `json:"tableARN"`
	TableBucketID string    `json:"tableBucketId"`
	Type          string    `json:"type"`
}

func (s3a *S3ApiServer) tableSummary(bucket *TableBucketMetadata, table *TableMetadata) tableSummary {
	return tableSummary{
		CreatedAt:     formatTime(table.Created),
		ModifiedAt:    formatTime(table.Modified),
		Name:          table.Name,
		Namespace:     [1]string{table.Namespace},
		NamespaceID:   table.NamespaceID,
		TableARN:      s3a.tableARN(bucket.Name, table.ID),
		TableBucketID: bucket.ID,
		Type:          tablesOwnerType,
	}
}

// GetTableHandler serves GetTable.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_GetTable.html
func (s3a *S3ApiServer) GetTableHandler(r *s3Request) (any, error) {
	query := r.URL.Query()
	arn, bucketARN, namespace, name := query.Get("tableArn"), query.Get("tableBucketARN"), query.Get("namespace"), query.Get("name")
	byName := bucketARN != "" && namespace != "" && name != ""
	if byName == (arn != "") {
		return nil, badRequest("A table must be specified either by tableArn, or by tableBucketARN, namespace and name.")
	}
	var bucketName, id string
	var err error
	if byName {
		bucketName, err = s3a.parseTableBucketARN(bucketARN)
	} else {
		bucketName, id, err = s3a.parseTableARN(arn)
	}
	if err != nil {
		return nil, err
	}
	if byName {
		if err := checkTableNames(namespace, name); err != nil {
			return nil, err
		}
	}

	bucket, err := s3a.metadata.GetTableBucket(r.Context(), bucketName)
	if err != nil {
		return nil, err
	}
	var table *TableMetadata
	if byName {
		table, err = s3a.metadata.GetTable(r.Context(), bucketName, namespace, name)
	} else {
		table, err = s3a.metadata.GetTableByID(r.Context(), bucketName, id)
	}
	if err != nil {
		return nil, err
	}
	return tableDescription{
		tableSummary:      s3a.tableSummary(bucket, table),
		CreatedBy:         s3a.accountID,
		Format:            tableFormat,
		ModifiedBy:        s3a.accountID,
		OwnerAccountID:    s3a.accountID,
		VersionToken:      table.VersionToken,
		WarehouseLocation: table.warehouseLocation(),
	}, nil
}

// warehouseLocation returns where the files of a table are.
func (t *TableMetadata) warehouseLocation() string { return "s3://" + t.Bucket }

// ListTablesHandler serves ListTables.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_ListTables.html
func (s3a *S3ApiServer) ListTablesHandler(r *s3Request) (any, error) {
	name, err := s3a.parseTableBucketARN(r.pathValue("tableBucketARN"))
	if err != nil {
		return nil, err
	}
	names, err := r.tablesQuery("maxTables")
	if err != nil {
		return nil, err
	}
	query := TablesQuery{Namespace: r.URL.Query().Get("namespace"), Prefix: names.Prefix, Limit: names.Limit + 1}
	query.AfterNamespace, query.AfterName, _ = strings.Cut(names.After, "/")
	if query.Namespace != "" && !tableNameFormat.MatchString(query.Namespace) {
		return nil, errInvalidNamespace
	}
	bucket, err := s3a.metadata.GetTableBucket(r.Context(), name)
	if err != nil {
		return nil, err
	}
	tables, err := s3a.metadata.ListTables(r.Context(), name, query)
	if err != nil {
		return nil, err
	}
	tables, token := page(tables, names.Limit, func(last *TableMetadata) string { return last.Namespace + "/" + last.Name })
	result := struct {
		ContinuationToken string         `json:"continuationToken,omitempty"`
		Tables            []tableSummary `json:"tables"`
	}{token, make([]tableSummary, len(tables))}
	for i, table := range tables {
		result.Tables[i] = s3a.tableSummary(bucket, table)
	}
	return result, nil
}

// DeleteTableHandler serves DeleteTable. The files of the table go with it: they
// cannot be read any more, and are deleted in the background.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_DeleteTable.html
func (s3a *S3ApiServer) DeleteTableHandler(r *s3Request) (any, error) {
	bucket, namespace, name, err := s3a.tableInPath(r)
	if err != nil {
		return nil, err
	}
	token := r.URL.Query().Get("versionToken")
	return nil, s3a.metadata.DeleteTable(r.Context(), bucket, namespace, name, func(table *TableMetadata) error {
		if token != "" && token != table.VersionToken {
			return errVersionToken
		}
		return nil
	})
}

// tableInPath returns the names of the table bucket, the namespace and the table
// in the path of a request.
func (s3a *S3ApiServer) tableInPath(r *s3Request) (bucket, namespace, name string, err error) {
	if bucket, namespace, err = s3a.namespaceInPath(r); err != nil {
		return "", "", "", err
	}
	name = r.pathValue("name")
	return bucket, namespace, name, checkTableNames(namespace, name)
}

var errInvalidTable = badRequest("The specified table name is not valid.")

func checkTableNames(namespace, name string) error {
	if !tableNameFormat.MatchString(namespace) {
		return errInvalidNamespace
	}
	if !tableNameFormat.MatchString(name) {
		return errInvalidTable
	}
	return nil
}

// tableStorageOperations are what clients can do with the files of a table. They
// cannot list or delete them.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-setting-up.html
var tableStorageOperations = []operation{
	opAbortMultipartUpload,
	opCompleteMultipartUpload,
	opCreateMultipartUpload,
	opGetObject,
	opHeadObject,
	opListParts,
	opPutObject,
	opUploadPart,
}
