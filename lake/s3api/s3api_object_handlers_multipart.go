package s3api

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"hash"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	xmlNamespace  = "http://s3.amazonaws.com/doc/2006-03-01/"
	maxPartNumber = 10000
)

// Types of checksums of objects that are uploaded in parts.
const (
	fullObjectChecksum = "FULL_OBJECT" // of all the data
	compositeChecksum  = "COMPOSITE"   // of the checksums of the parts
)

type initiateMultipartUploadResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	XMLNS    string   `xml:"xmlns,attr"`
	Bucket   string
	Key      string
	UploadID string `xml:"UploadId"`
}

// CreateMultipartUploadHandler serves CreateMultipartUpload.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html
func (s3a *S3ApiServer) CreateMultipartUploadHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkPutHeaders(r.Header); err != nil {
		return err
	}
	upload := &UploadMetadata{Initiated: time.Now().UTC()}
	var err error
	if upload.Headers, upload.UserMetadata, err = requestMetadata(r.Header); err != nil {
		return err
	}
	if upload.ChecksumAlgorithm, upload.ChecksumType, err = chosenChecksum(r.Header); err != nil {
		return err
	}
	uploadID := newUploadID(upload.Initiated)
	if err := s3a.metadata.CreateUpload(r.Context(), r.Bucket, r.Key, uploadID, upload); err != nil {
		return err
	}
	if upload.ChecksumAlgorithm != "" {
		w.Header().Set("x-amz-checksum-algorithm", upload.ChecksumAlgorithm)
		w.Header().Set("x-amz-checksum-type", upload.ChecksumType)
	}
	writeDocument(w, http.StatusOK, initiateMultipartUploadResult{XMLNS: xmlNamespace, Bucket: r.Bucket, Key: r.Key, UploadID: uploadID})
	return nil
}

// newUploadID returns an ID that sorts after those of older uploads.
func newUploadID(now time.Time) string {
	var random [10]byte
	rand.Read(random[:]) // never fails
	return fmt.Sprintf("%012x%x", now.UnixMilli(), random)
}

var uploadIDFormat = regexp.MustCompile(`^[0-9a-f]{32}$`)

// uploadID returns the ID in the query, which is the client's word for it.
func (r *s3Request) uploadID() (string, error) {
	id := r.URL.Query().Get("uploadId")
	if !uploadIDFormat.MatchString(id) {
		return "", ErrNoSuchUpload
	}
	return id, nil
}

// chosenChecksum returns which checksum the client wants for an object that it
// uploads in parts, or empty strings if it does not say.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
func chosenChecksum(h http.Header) (algorithm, kind string, err error) {
	algorithm, kind = strings.ToUpper(h.Get("X-Amz-Checksum-Algorithm")), strings.ToUpper(h.Get("X-Amz-Checksum-Type"))
	if algorithm == "" {
		if kind != "" {
			return "", "", invalidRequest("The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header.")
		}
		return "", "", nil
	}
	if strings.HasPrefix(algorithm, "XXHASH") {
		return "", "", errNotImplemented
	}
	if checksumAlgorithms[algorithm] == nil {
		return "", "", invalidRequest("Checksum algorithm provided is unsupported.")
	}
	var kinds []string
	if algorithm != defaultChecksum {
		kinds = append(kinds, compositeChecksum)
	}
	if strings.HasPrefix(algorithm, "CRC") {
		kinds = append(kinds, fullObjectChecksum)
	}
	if kind == "" {
		kind = kinds[0]
	}
	if !slices.Contains(kinds, kind) {
		return "", "", invalidRequest("The checksum type " + kind + " cannot be used with the checksum algorithm " + algorithm + ".")
	}
	return algorithm, kind, nil
}

// UploadPartHandler serves UploadPart.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html
func (s3a *S3ApiServer) UploadPartHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkPutHeaders(r.Header); err != nil {
		return err
	}
	number, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || number < 1 || number > maxPartNumber {
		return errInvalidPartNumber
	}
	uploadID, err := r.uploadID()
	if err != nil {
		return err
	}
	upload, err := s3a.metadata.GetUpload(r.Context(), r.Bucket, r.Key, uploadID)
	if err != nil {
		return err
	}
	algorithm := upload.ChecksumAlgorithm
	if algorithm == "" {
		algorithm = defaultChecksum
	}
	data, err := r.uploadedData(w, algorithm)
	if err != nil {
		return err
	}
	// The checksum of the object is made from those of the parts, so all need
	// the same algorithm. S3 insists on it only if the client has chosen one.
	var sum hash.Hash
	if data.checksum.algorithm != algorithm {
		if upload.ChecksumAlgorithm != "" {
			return invalidRequest("Checksum Type mismatch occurred, expected checksum Type: " + strings.ToLower(algorithm) + ", actual checksum Type: " + strings.ToLower(data.checksum.algorithm))
		}
		sum = checksumAlgorithms[algorithm]()
		data.Reader = io.TeeReader(data.Reader, sum)
	}

	part, err := s3a.storeData(r, data)
	if err != nil {
		return err
	}
	part.Number = number
	verified := part.Checksum
	if sum != nil {
		part.Checksum = &Checksum{Algorithm: algorithm, Value: base64.StdEncoding.EncodeToString(sum.Sum(nil))}
	}
	replaced, err := s3a.metadata.PutPart(r.Context(), r.Bucket, r.Key, uploadID, part)
	if err != nil {
		s3a.discardRefused(r, part.Chunks, err)
		return err
	}
	if replaced != nil {
		s3a.discardChunks(r, replaced.Chunks)
	}
	w.Header().Set("ETag", `"`+part.ETag+`"`)
	w.Header().Set("x-amz-checksum-"+strings.ToLower(verified.Algorithm), verified.Value)
	w.WriteHeader(http.StatusOK)
	return nil
}

// AbortMultipartUploadHandler serves AbortMultipartUpload.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html
func (s3a *S3ApiServer) AbortMultipartUploadHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkPutHeaders(r.Header); err != nil {
		return err
	}
	uploadID, err := r.uploadID()
	if err != nil {
		return err
	}
	parts, err := s3a.metadata.AbortUpload(r.Context(), r.Bucket, r.Key, uploadID)
	if err != nil {
		return err
	}
	var chunks []Chunk
	for _, part := range parts {
		chunks = append(chunks, part.Chunks...)
	}
	s3a.discardChunks(r, chunks)
	w.WriteHeader(http.StatusNoContent)
	return nil
}
