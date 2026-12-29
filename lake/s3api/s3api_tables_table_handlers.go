package s3api

import (
	"cmp"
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
	table := newTable(namespace, request.Name)
	if err := s3a.metadata.CreateTable(r.Context(), bucket, table); err != nil {
		return nil, err
	}
	return struct {
		TableARN     string `json:"tableARN"`
		VersionToken string `json:"versionToken"`
	}{s3a.tableARN(bucket, table.ID), table.VersionToken}, nil
}

// newTable returns a table that has no metadata file yet.
func newTable(namespace, name string) *TableMetadata {
	now := time.Now().UTC()
	return &TableMetadata{
		Namespace:    namespace,
		Name:         name,
		ID:           newUUID(),
		Created:      now,
		Modified:     now,
		VersionToken: newVersionToken(),
		Bucket:       newUUID() + tableStorageSuffix,
	}
}

func newVersionToken() string { return strings.ToLower(rand.Text()) }

// tableDescription is what GetTable says.
type tableDescription struct {
	tableSummary
	CreatedBy         string `json:"createdBy"`
	Format            string `json:"format"`
	MetadataLocation  string `json:"metadataLocation,omitempty"`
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
		MetadataLocation:  table.MetadataLocation,
		ModifiedBy:        s3a.accountID,
		OwnerAccountID:    s3a.accountID,
		VersionToken:      table.VersionToken,
		WarehouseLocation: table.warehouseLocation(),
	}, nil
}

// warehouseLocation returns where the files of a table are.
func (t *TableMetadata) warehouseLocation() string { return "s3://" + t.Bucket }

// MetadataKey returns the key of the metadata file in the bucket of a table.
func (t *TableMetadata) MetadataKey() string {
	return strings.TrimPrefix(t.MetadataLocation, t.warehouseLocation()+"/")
}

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
		return table.checkVersion(token)
	})
}

// RenameTableHandler serves RenameTable, which can also move a table to another
// namespace. Its files stay where they are.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_RenameTable.html
func (s3a *S3ApiServer) RenameTableHandler(r *s3Request) (any, error) {
	bucket, namespace, name, err := s3a.tableInPath(r)
	if err != nil {
		return nil, err
	}
	var request struct {
		NewName          string `json:"newName"`
		NewNamespaceName string `json:"newNamespaceName"`
		VersionToken     string `json:"versionToken"`
	}
	if err := r.parseBody(&request); err != nil {
		return nil, err
	}
	if request.NewName == "" && request.NewNamespaceName == "" {
		return nil, badRequest("newName or newNamespaceName must be specified.")
	}
	newNamespace, newName := cmp.Or(request.NewNamespaceName, namespace), cmp.Or(request.NewName, name)
	if err := checkTableNames(newNamespace, newName); err != nil {
		return nil, err
	}
	return nil, s3a.renameTable(r, bucket, namespace, name, newNamespace, newName, request.VersionToken)
}

// renameTable renames a version of a table, or any if the token is empty.
func (s3a *S3ApiServer) renameTable(r *s3Request, bucket, namespace, name, newNamespace, newName, versionToken string) error {
	return s3a.metadata.UpdateTable(r.Context(), bucket, namespace, name, func(table *TableMetadata) error {
		if err := table.checkVersion(versionToken); err != nil {
			return err
		}
		if newNamespace == namespace && newName == name {
			return ErrTableExists
		}
		table.Namespace, table.Name = newNamespace, newName
		table.changed()
		return nil
	})
}

// GetTableMetadataLocationHandler serves GetTableMetadataLocation.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_GetTableMetadataLocation.html
func (s3a *S3ApiServer) GetTableMetadataLocationHandler(r *s3Request) (any, error) {
	bucket, namespace, name, err := s3a.tableInPath(r)
	if err != nil {
		return nil, err
	}
	table, err := s3a.metadata.GetTable(r.Context(), bucket, namespace, name)
	if err != nil {
		return nil, err
	}
	return struct {
		MetadataLocation  string `json:"metadataLocation,omitempty"`
		VersionToken      string `json:"versionToken"`
		WarehouseLocation string `json:"warehouseLocation"`
	}{table.MetadataLocation, table.VersionToken, table.warehouseLocation()}, nil
}

// UpdateTableMetadataLocationHandler serves UpdateTableMetadataLocation, by which
// writers commit what they did to a table. Of those that began with the same
// version of it, only one succeeds.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_UpdateTableMetadataLocation.html
func (s3a *S3ApiServer) UpdateTableMetadataLocationHandler(r *s3Request) (any, error) {
	bucket, namespace, name, err := s3a.tableInPath(r)
	if err != nil {
		return nil, err
	}
	var request struct {
		MetadataLocation string `json:"metadataLocation"`
		VersionToken     string `json:"versionToken"`
	}
	if err := r.parseBody(&request); err != nil {
		return nil, err
	}
	if request.MetadataLocation == "" || request.VersionToken == "" {
		return nil, badRequest("metadataLocation and versionToken must be specified.")
	}
	var updated TableMetadata
	err = s3a.metadata.UpdateTable(r.Context(), bucket, namespace, name, func(table *TableMetadata) error {
		if err := table.checkVersion(request.VersionToken); err != nil {
			return err
		}
		if !table.isMetadataLocation(request.MetadataLocation) {
			return badRequest("The metadata location must begin with the warehouse location of the table, and end with .metadata.json or .metadata.json.gz.")
		}
		table.MetadataLocation = request.MetadataLocation
		table.changed()
		updated = *table
		return nil
	})
	if err != nil {
		return nil, err
	}
	return struct {
		MetadataLocation string    `json:"metadataLocation"`
		Name             string    `json:"name"`
		Namespace        [1]string `json:"namespace"`
		TableARN         string    `json:"tableARN"`
		VersionToken     string    `json:"versionToken"`
	}{updated.MetadataLocation, name, [1]string{namespace}, s3a.tableARN(bucket, updated.ID), updated.VersionToken}, nil
}

// checkVersion returns an error if a request is for another version of a table.
// The token is empty if it is for any.
func (t *TableMetadata) checkVersion(token string) error {
	if token != "" && token != t.VersionToken {
		return errVersionToken
	}
	return nil
}

// changed makes a new version of a table.
func (t *TableMetadata) changed() {
	t.VersionToken = newVersionToken()
	t.Modified = time.Now().UTC()
}

const maxMetadataLocation = 2048

func (t *TableMetadata) isMetadataLocation(location string) bool {
	key, ok := strings.CutPrefix(location, t.warehouseLocation()+"/")
	return ok && len(location) <= maxMetadataLocation &&
		(strings.HasSuffix(key, ".metadata.json") || strings.HasSuffix(key, ".metadata.json.gz"))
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
