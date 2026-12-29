package s3api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	icebergtable "github.com/apache/iceberg-go/table"
)

// The metadata file of a table says what is in it. A change to the table is a new
// file.
//
// https://iceberg.apache.org/spec/#table-metadata-fields

const maxMetadataFile = 50 << 20

var errMetadataFileTooLarge = badRequest("The metadata file of the table is larger than 50 MB.")

// emptyMetadataFields are fields that iceberg-go leaves out of a metadata file if
// there is nothing in them. Some clients in Java cannot do without them.
var emptyMetadataFields = map[string]json.RawMessage{
	"current-snapshot-id": json.RawMessage("-1"),
	"metadata-log":        json.RawMessage("[]"),
	"properties":          json.RawMessage("{}"),
	"refs":                json.RawMessage("{}"),
	"snapshot-log":        json.RawMessage("[]"),
	"snapshots":           json.RawMessage("[]"),
}

// marshalMetadata returns what is in the metadata file for this metadata.
func marshalMetadata(metadata icebergtable.Metadata) (json.RawMessage, error) {
	data, err := json.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	for name, value := range emptyMetadataFields {
		if fields[name] == nil {
			fields[name] = value
		}
	}
	if fields["schema"] != nil && fields["partition-spec"] == nil { // only version 1 has them
		fields["partition-spec"] = json.RawMessage("[]")
	}
	return json.Marshal(fields)
}

// newMetadataFile stores a metadata file for a version of a table, which refers to
// it from then on. It appears in the bucket once the store has that version. If it
// refuses the version, the chunks of the file must be discarded.
func (s3a *S3ApiServer) newMetadataFile(r *s3Request, table *TableMetadata, version int, data json.RawMessage) error {
	if len(data) > maxMetadataFile {
		return errMetadataFileTooLarge
	}
	checksum, err := newChecksumVerifier(http.Header{}, defaultChecksum)
	if err != nil {
		return err
	}
	stored, err := s3a.storeData(r, &uploadedData{bytes.NewReader(data), int64(len(data)), nil, checksum})
	if err != nil {
		return err
	}
	table.MetadataLocation = fmt.Sprintf("%s/metadata/%05d-%s.metadata.json", table.warehouseLocation(), version, newUUID())
	table.MetadataFile = stored.object(map[string]string{"Content-Type": "application/json"}, nil)
	return nil
}

// readMetadataFile returns what is in the current metadata file of a table. A
// client may have written it.
func (s3a *S3ApiServer) readMetadataFile(r *s3Request, table *TableMetadata) (json.RawMessage, error) {
	object, err := s3a.metadata.GetObject(r.Context(), table.Bucket, table.MetadataKey())
	switch {
	case errors.Is(err, ErrNoSuchBucket): // the table was deleted in the meantime
		return nil, ErrNoSuchTable
	case errors.Is(err, ErrNoSuchKey):
		return nil, badRequest("The metadata file of the table does not exist: " + table.MetadataLocation)
	case err != nil:
		return nil, err
	case object.Size > maxMetadataFile:
		return nil, errMetadataFileTooLarge
	}
	data := make([]byte, 0, object.Size)
	for _, chunk := range chunkRanges(object.Chunks, 0, object.Size) {
		body, err := s3a.volumes.open(r.Context(), chunk)
		if err != nil {
			return nil, err
		}
		n, err := io.ReadFull(body, data[len(data):len(data)+int(chunk.length)])
		body.Close()
		if err != nil {
			return nil, fmt.Errorf("%w: read %s: %w", errServiceUnavailable, chunk.FileID, err)
		}
		data = data[:len(data)+n]
	}
	if bytes.HasPrefix(data, []byte{0x1f, 0x8b}) {
		if data, err = gunzipMetadata(data); err != nil {
			return nil, err
		}
	}
	if !json.Valid(data) {
		return nil, invalidMetadataFile(table, errors.New("it is not JSON"))
	}
	return data, nil
}

// gunzipMetadata unpacks a metadata file.
func gunzipMetadata(data []byte) ([]byte, error) {
	unpacked, err := gzip.NewReader(bytes.NewReader(data))
	if err == nil {
		data, err = io.ReadAll(io.LimitReader(unpacked, maxMetadataFile+1))
	}
	if err != nil {
		return nil, badRequest("The metadata file of the table cannot be unpacked: " + err.Error())
	}
	if len(data) > maxMetadataFile {
		return nil, errMetadataFileTooLarge
	}
	return data, nil
}

func invalidMetadataFile(table *TableMetadata, err error) error {
	return badRequest("The metadata file of the table is not valid: " + table.MetadataLocation + ": " + err.Error())
}
