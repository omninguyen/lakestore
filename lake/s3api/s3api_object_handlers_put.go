package s3api

import (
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
	body, size, err := r.objectBody(w)
	if err != nil {
		return err
	}
	if size > maxPutSize {
		return errEntityTooLarge
	}
	object := &ObjectMetadata{Size: size}
	if object.Headers, object.UserMetadata, err = requestMetadata(r.Header); err != nil {
		return err
	}
	contentMD5, err := requestMD5(r.Header)
	if err != nil {
		return err
	}
	checksum, err := newChecksumVerifier(r.Header)
	if err != nil {
		return err
	}
	check, err := writeConditions(r.Header)
	if err != nil {
		return err
	}

	// Refuse what is bound to fail before the client sends its data.
	current, err := s3a.metadata.GetObject(r.Context(), r.Bucket, r.Key)
	if errors.Is(err, ErrNoSuchKey) {
		current = nil
	} else if err != nil {
		return err
	}
	if check != nil {
		if err := check(current); err != nil {
			return err
		}
	}

	md5Sum := md5.New()
	object.Chunks, err = s3a.volumes.upload(r.Context(), io.TeeReader(body, io.MultiWriter(md5Sum, checksum)), object.Size)
	if err == nil {
		// Only at its end does the body tell whether it is right.
		if _, err = io.ReadFull(body, make([]byte, 1)); err == io.EOF {
			err = nil
		} else if err == nil {
			err = errIncompleteBody
		}
	}
	if err == nil && contentMD5 != nil && string(contentMD5) != string(md5Sum.Sum(nil)) {
		err = errBadDigest
	}
	if err == nil {
		object.Checksum, err = checksum.verify(r.Trailer)
	}
	if err != nil {
		s3a.discardChunks(r, object.Chunks)
		return err
	}

	object.ETag = hex.EncodeToString(md5Sum.Sum(nil))
	object.LastModified = time.Now().UTC()
	if err := s3a.metadata.PutObject(r.Context(), r.Bucket, r.Key, object, check); err != nil {
		// After any other error, the object may have been written, and
		// needs its data.
		if refused := new(s3Error); errors.As(err, &refused) {
			s3a.discardChunks(r, object.Chunks)
		}
		return err
	}
	w.Header().Set("ETag", `"`+object.ETag+`"`)
	setChecksum(w.Header(), object.Checksum)
	w.WriteHeader(http.StatusOK)
	return nil
}

// discardChunks deletes the data of an object that is not stored after all.
func (s3a *S3ApiServer) discardChunks(r *s3Request, chunks []Chunk) {
	if err := s3a.volumes.discard(r.Context(), chunks); err != nil {
		s3a.log.Warn("unused data is left behind", "request_id", r.ID, "error", err)
	}
}

func checkPutHeaders(h http.Header) error {
	for name := range h {
		if strings.HasPrefix(name, "X-Amz-Grant-") {
			return errAccessControlListNotSupported
		}
		if strings.HasPrefix(name, "X-Amz-") && !strings.HasPrefix(name, "X-Amz-Meta-") &&
			!strings.HasPrefix(name, "X-Amz-Checksum-") && !slices.Contains(knownPutHeaders, name) {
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
