package s3api

import (
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// GetObjectHandler serves GetObject.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
func (s3a *S3ApiServer) GetObjectHandler(w http.ResponseWriter, r *s3Request) error {
	return s3a.readObject(w, r)
}

// HeadObjectHandler serves HeadObject: the answer to GetObject without a body.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
func (s3a *S3ApiServer) HeadObjectHandler(w http.ResponseWriter, r *s3Request) error {
	return s3a.readObject(w, r)
}

// unsupportedReadHeaders ask for something that would be wrong to ignore: to
// decrypt with the client's key, or to fail if somebody else owns the bucket.
var unsupportedReadHeaders = []string{
	"X-Amz-Expected-Bucket-Owner",
	"X-Amz-Server-Side-Encryption-Customer-Algorithm",
	"X-Amz-Server-Side-Encryption-Customer-Key",
	"X-Amz-Server-Side-Encryption-Customer-Key-Md5",
}

// responseOverrides are the query parameters that replace a response header.
var responseOverrides = map[string]string{
	"response-cache-control":       "Cache-Control",
	"response-content-disposition": "Content-Disposition",
	"response-content-encoding":    "Content-Encoding",
	"response-content-language":    "Content-Language",
	"response-content-type":        "Content-Type",
	"response-expires":             "Expires",
}

func (s3a *S3ApiServer) readObject(w http.ResponseWriter, r *s3Request) error {
	for _, name := range unsupportedReadHeaders {
		if r.Header.Get(name) != "" {
			return errNotImplemented
		}
	}
	object, err := s3a.metadata.GetObject(r.Context(), r.Bucket, r.Key)
	if err != nil {
		return err
	}
	switch checkConditions(r.Header, object) {
	case http.StatusPreconditionFailed:
		return errPreconditionFailed
	case http.StatusNotModified:
		setValidators(w.Header(), object)
		for _, name := range []string{"Cache-Control", "Expires"} {
			if value := object.Headers[name]; value != "" {
				w.Header().Set(name, value)
			}
		}
		w.WriteHeader(http.StatusNotModified)
		return nil
	}

	offset, length, partial := int64(0), object.Size, false
	if ifRangeMatches(r.Header.Get("If-Range"), object) {
		offset, length, partial, err = parseRange(r.Header.Get("Range"), object.Size)
		if err != nil {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", object.Size))
			return err
		}
	}

	// Get hold of the data before sending anything, so that a failure can
	// still be reported.
	var ranges []chunkRange
	var body io.ReadCloser
	if r.Method != http.MethodHead {
		ranges = chunkRanges(object.Chunks, offset, length)
	}
	if len(ranges) > 0 {
		if body, err = s3a.volumes.open(r.Context(), ranges[0]); err != nil {
			return err
		}
	}

	setObjectHeaders(w.Header(), r, object)
	if !partial && strings.EqualFold(r.Header.Get("X-Amz-Checksum-Mode"), "ENABLED") {
		setChecksum(w.Header(), object.Checksum)
	}
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if partial {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+length-1, object.Size))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	for i, chunk := range ranges {
		if i > 0 {
			if body, err = s3a.volumes.open(r.Context(), chunk); err != nil {
				return err
			}
		}
		_, err := io.CopyN(w, body, chunk.length)
		body.Close()
		if err != nil {
			return fmt.Errorf("send %s: %w", chunk.FileID, err)
		}
	}
	return nil
}

func setValidators(h http.Header, object *ObjectMetadata) {
	h.Set("ETag", `"`+object.ETag+`"`)
	h.Set("Last-Modified", object.LastModified.UTC().Format(http.TimeFormat))
}

func setObjectHeaders(h http.Header, r *s3Request, object *ObjectMetadata) {
	setValidators(h, object)
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Type", "binary/octet-stream") // S3's default
	for name, value := range object.Headers {
		h.Set(name, value)
	}
	for name, value := range object.UserMetadata {
		// Set would capitalize the name. S3 sends lower case, and some clients
		// look for just that. Like S3, encode what is not ASCII.
		h["x-amz-meta-"+name] = []string{mime.BEncoding.Encode("UTF-8", value)}
	}
	query := r.URL.Query()
	for param, name := range responseOverrides {
		if value := query.Get(param); value != "" {
			h.Set(name, value)
		}
	}
}

// checkConditions evaluates the If-* headers of a read, in the order of RFC
// 9110, section 13.2.2. It returns the status to answer with.
func checkConditions(h http.Header, object *ObjectMetadata) int {
	modified := object.LastModified.Truncate(time.Second) // the precision of the headers
	if match := h.Values("If-Match"); len(match) > 0 {
		if !etagMatches(match, object.ETag, false) {
			return http.StatusPreconditionFailed
		}
	} else if since, err := http.ParseTime(h.Get("If-Unmodified-Since")); err == nil && modified.After(since) {
		return http.StatusPreconditionFailed
	}
	if noneMatch := h.Values("If-None-Match"); len(noneMatch) > 0 {
		if etagMatches(noneMatch, object.ETag, true) {
			return http.StatusNotModified
		}
	} else if since, err := http.ParseTime(h.Get("If-Modified-Since")); err == nil && !modified.After(since) {
		return http.StatusNotModified
	}
	return http.StatusOK
}

// etagMatches reports whether one of the ETags in the header values is etag.
// Like S3, it accepts ETags without quotes.
func etagMatches(values []string, etag string, allowWeak bool) bool {
	for tag := range strings.SplitSeq(strings.Join(values, ","), ",") {
		tag = strings.TrimSpace(tag)
		if allowWeak {
			tag = strings.TrimPrefix(tag, "W/")
		}
		if tag == "*" || strings.Trim(tag, `"`) == etag {
			return true
		}
	}
	return false
}

// ifRangeMatches reports whether the Range header applies. A client that
// resumes a download uses If-Range to get the whole object if it has changed.
func ifRangeMatches(ifRange string, object *ObjectMetadata) bool {
	if ifRange == "" {
		return true
	}
	if t, err := http.ParseTime(ifRange); err == nil {
		return t.Equal(object.LastModified.Truncate(time.Second))
	}
	return etagMatches([]string{ifRange}, object.ETag, false)
}

// parseRange returns which part of an object of the given size a Range header
// asks for. As RFC 9110 demands, it ignores a header that is not valid. It also
// ignores one with several ranges, which S3 does not support.
func parseRange(header string, size int64) (offset, length int64, partial bool, err error) {
	unit, spec, _ := strings.Cut(header, "=")
	first, last, ok := strings.Cut(strings.TrimSpace(spec), "-")
	if !strings.EqualFold(unit, "bytes") || !ok || first == "" && last == "" || strings.Contains(spec, ",") {
		return 0, size, false, nil
	}
	from, to := int64(0), int64(math.MaxInt64)
	if first != "" {
		if from, ok = parsePosition(first); !ok {
			return 0, size, false, nil
		}
	}
	if last != "" {
		if to, ok = parsePosition(last); !ok || first != "" && to < from {
			return 0, size, false, nil
		}
	}
	if first == "" { // the last bytes of the object
		from, to = size-min(to, size), size-1
	}
	if from >= size {
		return 0, 0, false, errInvalidRange
	}
	return from, min(to, size-1) - from + 1, true, nil
}

func parsePosition(s string) (int64, bool) {
	n, err := strconv.ParseUint(s, 10, 63)
	if errors.Is(err, strconv.ErrRange) {
		return math.MaxInt64, true // beyond the end of any object
	}
	return int64(n), err == nil
}
