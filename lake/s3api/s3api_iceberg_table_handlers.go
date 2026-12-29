package s3api

import (
	"encoding/json"
	"errors"
	"strconv"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

// icebergTableName is the name of a table in requests and lists.
type icebergTableName struct {
	Namespace []string `json:"namespace"`
	Name      string   `json:"name"`
}

// icebergTable returns the names of the table bucket, the namespace and the table
// in the path of a request, as icebergNamespace does.
func (s3a *S3ApiServer) icebergTable(r *s3Request) (bucket, namespace, name string, err error) {
	if bucket, namespace, err = s3a.icebergNamespace(r); err != nil {
		return "", "", "", noSuchTable(err)
	}
	if name = r.pathValue("table"); !tableNameFormat.MatchString(name) {
		return "", "", "", ErrNoSuchTable
	}
	return bucket, namespace, name, nil
}

// noSuchTable returns the error for a table that is not found. If not even its
// namespace exists, clients want to know the same.
func noSuchTable(err error) error {
	if errors.Is(err, ErrNoSuchNamespace) {
		return ErrNoSuchTable
	}
	return err
}

// IcebergListTablesHandler serves listTables.
func (s3a *S3ApiServer) IcebergListTablesHandler(r *s3Request) (any, error) {
	bucket, namespace, err := s3a.icebergNamespace(r)
	if err != nil {
		return nil, err
	}
	tables, token, err := icebergList(r, func(after string, limit int) ([]*TableMetadata, error) {
		return s3a.metadata.ListTables(r.Context(), bucket, TablesQuery{Namespace: namespace, AfterNamespace: namespace, AfterName: after, Limit: limit})
	}, func(table *TableMetadata) string { return table.Name })
	if err != nil {
		return nil, err
	}
	result := struct {
		NextPageToken string             `json:"next-page-token,omitempty"`
		Identifiers   []icebergTableName `json:"identifiers"`
	}{token, make([]icebergTableName, len(tables))}
	for i, table := range tables {
		result.Identifiers[i] = icebergTableName{[]string{namespace}, table.Name}
	}
	return result, nil
}

// icebergLoadTableResult is what createTable and loadTable say.
type icebergLoadTableResult struct {
	MetadataLocation string          `json:"metadata-location"`
	Metadata         json.RawMessage `json:"metadata"`
	Config           struct{}        `json:"config"`
}

// IcebergCreateTableHandler serves createTable. Unlike CreateTable of S3 Tables,
// it also writes the first metadata file.
func (s3a *S3ApiServer) IcebergCreateTableHandler(r *s3Request) (any, error) {
	bucket, namespace, err := s3a.icebergNamespace(r)
	if err != nil {
		return nil, err
	}
	var request struct {
		Name          string                         `json:"name"`
		Location      string                         `json:"location"`
		Schema        *iceberg.Schema                `json:"schema"`
		PartitionSpec *iceberg.UnboundPartitionSpec  `json:"partition-spec"`
		WriteOrder    *icebergtable.UnboundSortOrder `json:"write-order"`
		StageCreate   bool                           `json:"stage-create"`
		Properties    iceberg.Properties             `json:"properties"`
	}
	if err := r.parseIcebergBody(&request); err != nil {
		return nil, err
	}
	switch {
	case !tableNameFormat.MatchString(request.Name):
		return nil, errInvalidTable
	case request.StageCreate:
		return nil, badRequest("stage-create is not supported: create the table first, then write to it.")
	case request.Location != "":
		return nil, badRequest("location is not supported: S3 Tables chooses where the files of a table are.")
	case request.Schema == nil:
		return nil, badRequest("A table must have a schema.")
	}
	partitionSpec, writeOrder := iceberg.UnpartitionedSpec, icebergtable.UnsortedSortOrder
	if request.PartitionSpec != nil {
		partitionSpec = &request.PartitionSpec.PartitionSpec
	}
	if request.WriteOrder != nil {
		writeOrder = request.WriteOrder.SortOrder
	}
	table := newTable(namespace, request.Name)
	metadata, err := icebergtable.NewMetadata(request.Schema, partitionSpec, writeOrder, table.warehouseLocation(), request.Properties)
	if err != nil {
		return nil, badRequest("The table is not valid: " + err.Error())
	}
	data, err := marshalMetadata(metadata)
	if err != nil {
		return nil, err
	}
	if err := s3a.newMetadataFile(r, table, 0, data); err != nil {
		return nil, err
	}
	if err := s3a.metadata.CreateTable(r.Context(), bucket, table); err != nil {
		s3a.discardRefused(r, table.MetadataFile.Chunks, err)
		return nil, err
	}
	return icebergLoadTableResult{MetadataLocation: table.MetadataLocation, Metadata: data}, nil
}

// getIcebergTable returns the table that a request is for. One that has no
// metadata file yet does not exist for clients of Iceberg.
func (s3a *S3ApiServer) getIcebergTable(r *s3Request) (bucket string, table *TableMetadata, err error) {
	bucket, namespace, name, err := s3a.icebergTable(r)
	if err != nil {
		return "", nil, err
	}
	table, err = s3a.metadata.GetTable(r.Context(), bucket, namespace, name)
	if err == nil && table.MetadataLocation == "" {
		err = ErrNoSuchTable
	}
	return bucket, table, noSuchTable(err)
}

// IcebergLoadTableHandler serves loadTable. Clients get the metadata file as it is,
// also if they ask only for the snapshots with a name.
func (s3a *S3ApiServer) IcebergLoadTableHandler(r *s3Request) (any, error) {
	_, table, err := s3a.getIcebergTable(r)
	if err != nil {
		return nil, err
	}
	data, err := s3a.readMetadataFile(r, table)
	if err != nil {
		return nil, err
	}
	return icebergLoadTableResult{MetadataLocation: table.MetadataLocation, Metadata: data}, nil
}

// IcebergTableExistsHandler serves tableExists.
func (s3a *S3ApiServer) IcebergTableExistsHandler(r *s3Request) (any, error) {
	_, _, err := s3a.getIcebergTable(r)
	return nil, err
}

// IcebergDropTableHandler serves dropTable. As the files of a table always go with
// it, the client must ask for that.
func (s3a *S3ApiServer) IcebergDropTableHandler(r *s3Request) (any, error) {
	bucket, namespace, name, err := s3a.icebergTable(r)
	if err != nil {
		return nil, err
	}
	if purge, _ := strconv.ParseBool(r.URL.Query().Get("purgeRequested")); !purge {
		return nil, badRequest("A table can only be dropped together with its files: purgeRequested must be true.")
	}
	return nil, noSuchTable(s3a.metadata.DeleteTable(r.Context(), bucket, namespace, name, nil))
}

// IcebergRenameTableHandler serves renameTable.
func (s3a *S3ApiServer) IcebergRenameTableHandler(r *s3Request) (any, error) {
	bucket, err := s3a.parseTableBucketARN(r.pathValue("prefix"))
	if err != nil {
		return nil, err
	}
	var request struct {
		Source      icebergTableName `json:"source"`
		Destination icebergTableName `json:"destination"`
	}
	if err := r.parseIcebergBody(&request); err != nil {
		return nil, err
	}
	from, to := request.Source, request.Destination
	if len(from.Namespace) != 1 || checkTableNames(from.Namespace[0], from.Name) != nil {
		return nil, ErrNoSuchTable
	}
	if len(to.Namespace) != 1 {
		return nil, errNamespaceLevels
	}
	if err := checkTableNames(to.Namespace[0], to.Name); err != nil {
		return nil, err
	}
	return nil, s3a.renameTable(r, bucket, from.Namespace[0], from.Name, to.Namespace[0], to.Name, "")
}
