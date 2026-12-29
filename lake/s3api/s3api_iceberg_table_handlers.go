package s3api

import (
	"errors"
	"strconv"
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

// IcebergTableExistsHandler serves tableExists.
func (s3a *S3ApiServer) IcebergTableExistsHandler(r *s3Request) (any, error) {
	bucket, namespace, name, err := s3a.icebergTable(r)
	if err != nil {
		return nil, err
	}
	_, err = s3a.metadata.GetTable(r.Context(), bucket, namespace, name)
	return nil, noSuchTable(err)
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
