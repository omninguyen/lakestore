package s3api

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxPutSize      = 5 << 30
	maxMetadataSize = 2 << 10 // of the user metadata, and of the other headers
)

// storedHeaders are the headers of an upload that are sent with every download.
var storedHeaders = []string{
	"Cache-Control",
	"Content-Disposition",
	"Content-Encoding",
	"Content-Language",
	"Content-Type",
	"Expires",
}

// knownPutHeaders are the x-amz-* headers that PutObject handles or can ignore,
// besides user metadata and checksums. Others ask for something that would be
// wrong to ignore, such as encryption or a copy of another object.
var knownPutHeaders = []string{
	"X-Amz-Acl",
	"X-Amz-Api-Version", // from clients in C++, for the only version there is
	"X-Amz-Content-Sha256",
	"X-Amz-Date",
	"X-Amz-Decoded-Content-Length",
	"X-Amz-Request-Payer",
	"X-Amz-Sdk-Checksum-Algorithm",
	"X-Amz-Storage-Class",
	"X-Amz-Trailer",
	"X-Amz-User-Agent",
}

// PutObjectHandler serves PutObject. The object appears once all its data is
// stored and verified. Until then, readers get the object it replaces.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
func (s3a *S3ApiServer) PutObjectHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkPutHeaders(r.Header); err != nil {
		return err
	}
	data, err := r.uploadedData(w, defaultChecksum)
	if err != nil {
		return err
	}
	headers, userMetadata, err := requestMetadata(r.Header)
	if err != nil {
		return err
	}
	check, err := writeConditions(r.Header)
	if err != nil {
		return err
	}

	// Refuse what is bound to fail before the client sends its data.
	if err := s3a.checkWrite(r, check); err != nil {
		return err
	}

	stored, err := s3a.storeData(r, data)
	if err != nil {
		return err
	}
	if err := s3a.putStored(r, stored, headers, userMetadata, check); err != nil {
		return err
	}
	w.Header().Set("ETag", `"`+stored.ETag+`"`)
	setChecksum(w.Header(), stored.Checksum)
	w.WriteHeader(http.StatusOK)
	return nil
}

// checkWrite reports whether an object could be written now. A check can be nil.
func (s3a *S3ApiServer) checkWrite(r *s3Request, check func(current *ObjectMetadata) error) error {
	current, err := s3a.metadata.GetObject(r.Context(), r.Bucket, r.Key)
	if errors.Is(err, ErrNoSuchKey) {
		current = nil
	} else if err != nil {
		return err
	}
	if check != nil {
		return check(current)
	}
	return nil
}

// putStored adds the object with this data, which is discarded if that fails.
func (s3a *S3ApiServer) putStored(r *s3Request, data *PartMetadata, headers, userMetadata map[string]string, check func(current *ObjectMetadata) error) error {
	err := s3a.metadata.PutObject(r.Context(), r.Bucket, r.Key, data.object(headers, userMetadata), check)
	if err != nil {
		s3a.discardRefused(r, data.Chunks, err)
	}
	return err
}

// object returns an object with this data.
func (data *PartMetadata) object(headers, userMetadata map[string]string) *ObjectMetadata {
	return &ObjectMetadata{
		Size:         data.Size,
		ETag:         data.ETag,
		LastModified: data.LastModified,
		Headers:      headers,
		UserMetadata: userMetadata,
		Checksum:     data.Checksum,
		Chunks:       data.Chunks,
	}
}

// uploadedData is the data in a request, and what the client says about it.
type uploadedData struct {
	io.Reader
	size     int64
	md5      []byte // nil if the client did not send it
	checksum *checksumVerifier
}

// uploadedData returns the data in the request body. If the client sent no
// checksum, one with the given algorithm is computed.
func (r *s3Request) uploadedData(w http.ResponseWriter, algorithm string) (*uploadedData, error) {
	body, size, err := r.objectBody(w)
	if err != nil {
		return nil, err
	}
	if size > maxPutSize {
		return nil, errEntityTooLarge
	}
	sum, err := requestMD5(r.Header)
	if err != nil {
		return nil, err
	}
	checksum, err := newChecksumVerifier(r.Header, algorithm)
	if err != nil {
		return nil, err
	}
	return &uploadedData{body, size, sum, checksum}, nil
}

// storeData stores the data of a request on the volume servers and verifies it.
func (s3a *S3ApiServer) storeData(r *s3Request, data *uploadedData) (*PartMetadata, error) {
	md5Sum := md5.New()
	chunks, unused, err := s3a.volumes.upload(r.Context(), io.TeeReader(data, io.MultiWriter(md5Sum, data.checksum)), data.size)
	if err == nil {
		// Only at its end does the body tell whether it is right.
		if _, err = io.ReadFull(data, make([]byte, 1)); err == io.EOF {
			err = nil
		} else if err == nil {
			err = errIncompleteBody
		}
	}
	if err == nil && data.md5 != nil && string(data.md5) != string(md5Sum.Sum(nil)) {
		err = errBadDigest
	}
	var checksum *Checksum
	if err == nil {
		checksum, err = data.checksum.verify(r.Trailer)
	}
	if err != nil {
		unused = append(unused, chunks...)
	}
	s3a.discardChunks(r, unused)
	if err != nil {
		return nil, err
	}
	return &PartMetadata{
		Size:         data.size,
		ETag:         hex.EncodeToString(md5Sum.Sum(nil)),
		LastModified: time.Now().UTC(),
		Checksum:     checksum,
		Chunks:       chunks,
	}, nil
}

// discardRefused discards data whose metadata could not be written. After an
// error that is not from S3, the metadata may be there and needs the data.
func (s3a *S3ApiServer) discardRefused(r *s3Request, chunks []Chunk, err error) {
	if refused := new(s3Error); errors.As(err, &refused) {
		s3a.discardChunks(r, chunks)
	}
}

// discardChunks has chunks deleted that nothing refers to, even if the client is
// gone.
func (s3a *S3ApiServer) discardChunks(r *s3Request, chunks []Chunk) {
	if len(chunks) == 0 {
		return
	}
	if err := s3a.metadata.AddGarbage(context.WithoutCancel(r.Context()), NewGarbage(chunks)); err != nil {
		s3a.log.Error("unused data is left behind", "request_id", r.ID, "chunks", chunks, "error", err)
	}
}

// checkPutHeaders refuses headers of a write that are not known. Some may be
// known only for this operation.
func checkPutHeaders(h http.Header, known ...string) error {
	for name := range h {
		if strings.HasPrefix(name, "X-Amz-Grant-") {
			return errAccessControlListNotSupported
		}
		if strings.HasPrefix(name, "X-Amz-") && !strings.HasPrefix(name, "X-Amz-Meta-") &&
			!strings.HasPrefix(name, "X-Amz-Checksum-") && !slices.Contains(knownPutHeaders, name) && !slices.Contains(known, name) {
			return errNotImplemented
		}
	}
	if acl := h.Get("X-Amz-Acl"); acl != "" && acl != "bucket-owner-full-control" {
		return errAccessControlListNotSupported
	}
	if class := h.Get("X-Amz-Storage-Class"); class != "" && class != "STANDARD" {
		return errInvalidStorageClass
	}
	if strings.Contains(strings.ToLower(h.Get("Content-Encoding")), "aws-chunked") && !isStreaming(h) {
		return errNotImplemented
	}
	return nil
}

// requestMetadata returns what to store of the request headers.
func requestMetadata(h http.Header) (headers, userMetadata map[string]string, err error) {
	headers, userMetadata = make(map[string]string), make(map[string]string)
	size, userSize := 0, 0
	for name, values := range h {
		value := strings.Join(values, ",")
		if name == "Content-Encoding" && isStreaming(h) {
			if value = withoutAWSChunked(value); value == "" {
				continue
			}
		}
		userName, isUser := strings.CutPrefix(name, "X-Amz-Meta-")
		if !isUser && !slices.Contains(storedHeaders, name) {
			continue
		}
		if !utf8.ValidString(value) {
			return nil, nil, &s3Error{"InvalidArgument", "The value of the header " + name + " is not valid UTF-8.", http.StatusBadRequest}
		}
		if !isUser {
			headers[name] = value
			size += len(name) + len(value)
			continue
		}
		if decoded, err := new(mime.WordDecoder).DecodeHeader(value); err == nil {
			value = decoded
		}
		userMetadata[strings.ToLower(userName)] = value
		userSize += len(userName) + len(value)
	}
	if size > maxMetadataSize || userSize > maxMetadataSize {
		return nil, nil, errMetadataTooLarge
	}
	return headers, userMetadata, nil
}

func requestMD5(h http.Header) ([]byte, error) {
	if len(h.Values("Content-Md5")) == 0 {
		return nil, nil
	}
	sum, err := base64.StdEncoding.DecodeString(h.Get("Content-Md5"))
	if err != nil || len(sum) != md5.Size {
		return nil, errInvalidDigest
	}
	return sum, nil
}

// writeConditions returns a function that checks the current object against the
// If-* headers of a write, or nil if there are none.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
func writeConditions(h http.Header) (func(current *ObjectMetadata) error, error) {
	match, noneMatch := h.Values("If-Match"), h.Values("If-None-Match")
	if len(noneMatch) > 0 && strings.Join(noneMatch, ",") != "*" || h.Get("If-Modified-Since") != "" || h.Get("If-Unmodified-Since") != "" {
		return nil, errNotImplemented // S3 only has these conditions for reads
	}
	if len(match) == 0 && len(noneMatch) == 0 {
		return nil, nil
	}
	return func(current *ObjectMetadata) error {
		if len(match) > 0 && current == nil {
			return ErrNoSuchKey
		}
		if len(match) > 0 && !etagMatches(match, current.ETag, false) || len(noneMatch) > 0 && current != nil {
			return errPreconditionFailed
		}
		return nil
	}, nil
}
