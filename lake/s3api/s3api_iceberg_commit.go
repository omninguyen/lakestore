package s3api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

// maxCommitAttempts is how often to try a commit while others keep changing the
// table.
const maxCommitAttempts = 10

var (
	errTooManyCommits = conflict("The table keeps changing. Try again.")
	// errCommitStateUnknown tells clients to keep the files of the commit, because
	// the table may have them.
	errCommitStateUnknown = &s3Error{"CommitStateUnknownException", "It is not known whether the commit succeeded.", http.StatusInternalServerError}
)

// IcebergUpdateTableHandler serves updateTable, by which clients commit what they
// did to a table. They say what must be true of the table for that, and how to
// change its metadata. So unlike with UpdateTableMetadataLocation, commits that
// have nothing to do with each other all succeed.
func (s3a *S3ApiServer) IcebergUpdateTableHandler(r *s3Request) (any, error) {
	for range maxCommitAttempts {
		result, err := s3a.tryCommit(r)
		if !errors.Is(err, errVersionToken) {
			return result, err
		}
	}
	return nil, errTooManyCommits
}

// icebergCommitResult is what updateTable says.
type icebergCommitResult struct {
	MetadataLocation string          `json:"metadata-location"`
	Metadata         json.RawMessage `json:"metadata"`
}

// tryCommit makes the change that a request asks for to the current version of the
// table. It returns errVersionToken if there is a newer one in the end.
func (s3a *S3ApiServer) tryCommit(r *s3Request) (any, error) {
	commit, err := r.parseIcebergCommit() // again in each attempt, as it may be changed
	if err != nil {
		return nil, err
	}
	bucket, table, err := s3a.getIcebergTable(r)
	if err != nil {
		return nil, err
	}
	data, err := s3a.readMetadataFile(r, table)
	if err != nil {
		return nil, err
	}
	base, err := parseMetadata(data)
	if err != nil {
		return nil, invalidMetadataFile(table, err)
	}
	metadata, err := commit.apply(base, table.MetadataLocation)
	if err != nil {
		return nil, err
	}
	if metadata == nil {
		return icebergCommitResult{table.MetadataLocation, data}, nil
	}

	if data, err = marshalMetadata(metadata); err != nil {
		return nil, err
	}
	changed := *table
	if err := s3a.newMetadataFile(r, &changed, metadataVersion(table.MetadataLocation)+1, data); err != nil {
		return nil, err
	}
	err = s3a.metadata.UpdateTable(r.Context(), bucket, table.Namespace, table.Name, func(current *TableMetadata) error {
		if err := current.checkVersion(table.VersionToken); err != nil {
			return err
		}
		current.MetadataLocation, current.MetadataFile = changed.MetadataLocation, changed.MetadataFile
		current.changed()
		return nil
	})
	if err != nil {
		s3a.discardRefused(r, changed.MetadataFile.Chunks, err)
		if refused := new(s3Error); !errors.As(err, &refused) {
			err = fmt.Errorf("%w: %w", errCommitStateUnknown, err)
		}
		return nil, noSuchTable(err)
	}
	return icebergCommitResult{changed.MetadataLocation, data}, nil
}

// icebergCommit is what a client wants to do to a table.
type icebergCommit struct {
	requirements icebergtable.Requirements
	updates      icebergtable.Updates
}

func (r *s3Request) parseIcebergCommit() (*icebergCommit, error) {
	var request struct {
		Requirements []map[string]json.RawMessage `json:"requirements"`
		Updates      icebergtable.Updates         `json:"updates"`
	}
	if err := r.parseIcebergBody(&request); err != nil {
		return nil, err
	}
	// Some clients leave out the snapshot of a branch that must not exist, but
	// iceberg-go insists on null.
	for _, requirement := range request.Requirements {
		if string(requirement["type"]) == `"assert-ref-snapshot-id"` && requirement["snapshot-id"] == nil {
			requirement["snapshot-id"] = json.RawMessage("null")
		}
	}
	data, err := json.Marshal(request.Requirements)
	if err != nil {
		return nil, err
	}
	commit := &icebergCommit{updates: request.Updates}
	if err := json.Unmarshal(data, &commit.requirements); err != nil {
		return nil, badRequest("The requirements are not valid: " + err.Error())
	}
	return commit, nil
}

// apply returns the metadata of a table after the commit, or nil if nothing
// changes. The location is that of the file with the current metadata.
func (commit *icebergCommit) apply(base icebergtable.Metadata, location string) (icebergtable.Metadata, error) {
	for _, requirement := range commit.requirements {
		if err := requirement.Validate(base); err != nil {
			return nil, commitFailed(err)
		}
	}
	builder, err := icebergtable.MetadataBuilderFromBase(base, location)
	if err != nil {
		return nil, badRequest("The metadata of the table is not valid: " + err.Error())
	}
	for _, update := range commit.updates {
		if err := update.Apply(builder); errors.Is(err, icebergtable.ErrCommitFailed) {
			return nil, commitFailed(err) // it was made for an older version of the table
		} else if err != nil {
			return nil, badRequest("The update " + update.Action() + " is not valid: " + err.Error())
		}
	}
	if !builder.HasChanges() {
		return nil, nil
	}
	metadata, err := builder.Build()
	if err != nil {
		return nil, badRequest("The updates are not valid: " + err.Error())
	}
	if strings.TrimSuffix(metadata.Location(), "/") != strings.TrimSuffix(base.Location(), "/") {
		return nil, badRequest("The location of a table cannot be changed.")
	}
	if base.TableUUID() != uuid.Nil && metadata.TableUUID() != base.TableUUID() {
		return nil, badRequest("The UUID of a table cannot be changed.")
	}
	return metadata, nil
}

func commitFailed(err error) error {
	return conflict("The commit failed: " + err.Error())
}

// knownMetadataFields are the fields of a metadata file that iceberg-go keeps.
var knownMetadataFields = []string{
	"current-schema-id",
	"current-snapshot-id",
	"default-sort-order-id",
	"default-spec-id",
	"encryption-keys",
	"format-version",
	"last-column-id",
	"last-partition-id",
	"last-sequence-number",
	"last-updated-ms",
	"location",
	"metadata-log",
	"next-row-id",
	"partition-spec",
	"partition-specs",
	"partition-statistics",
	"properties",
	"refs",
	"schema",
	"schemas",
	"snapshot-log",
	"snapshots",
	"sort-orders",
	"statistics",
	"table-uuid",
}

// parseMetadata parses a metadata file that is going to be changed. It fails if the
// next file would lack something that this one has.
func parseMetadata(data json.RawMessage) (icebergtable.Metadata, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	for name := range fields {
		if !slices.Contains(knownMetadataFields, name) {
			return nil, errors.New("the field " + name + " is not known")
		}
	}
	return icebergtable.ParseMetadataBytes(data)
}

// metadataVersion returns the number that the name of a metadata file begins with,
// or -1 if a client gave it another name.
func metadataVersion(location string) int {
	name := location[strings.LastIndex(location, "/")+1:]
	number, _, _ := strings.Cut(name, "-")
	version, err := strconv.ParseUint(number, 10, 31)
	if err != nil {
		return -1
	}
	return int(version)
}
