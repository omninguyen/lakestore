package s3api

import (
	"cmp"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// copySourceHeaders are the headers of a copy that say what to copy. S3 has
// more, but they are for what this gateway does not support.
var copySourceHeaders = []string{
	"X-Amz-Copy-Source",
	"X-Amz-Copy-Source-If-Match",
	"X-Amz-Copy-Source-If-Modified-Since",
	"X-Amz-Copy-Source-If-None-Match",
	"X-Amz-Copy-Source-If-Unmodified-Since",
}

type copyObjectResult struct {
	XMLName      xml.Name `xml:"CopyObjectResult"`
	XMLNS        string   `xml:"xmlns,attr"`
	LastModified string
	ETag         string
	ChecksumType string
	Checksum     checksumElement
}

func newCopyObjectResult(etag string, modified time.Time, checksum *Checksum) copyObjectResult {
	return copyObjectResult{
		XMLNS:        xmlNamespace,
		LastModified: formatTime(modified),
		ETag:         `"` + etag + `"`,
		ChecksumType: checksum.kind(),
		Checksum:     newChecksumElement(checksum),
	}
}

// CopyObjectHandler serves CopyObject. The copy gets its own chunks. Whatever
// happens to the source meanwhile, it is a copy of what was there at the start,
// because garbage is kept for longer than this takes.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
func (s3a *S3ApiServer) CopyObjectHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkCopyHeaders(r.Header, "X-Amz-Metadata-Directive", "X-Amz-Object-Annotation-Directive", "X-Amz-Tagging-Directive"); err != nil {
		return err
	}
	algorithm, _, err := chosenChecksum(r.Header)
	if err != nil {
		return err
	}
	newMetadata, err := directive(r.Header, "X-Amz-Metadata-Directive", "REPLACE")
	if err != nil {
		return err
	}
	// Objects have no tags and annotations yet, so either way, a copy has none.
	newTags, err := directive(r.Header, "X-Amz-Tagging-Directive", "REPLACE")
	if err != nil {
		return err
	}
	if _, err := directive(r.Header, "X-Amz-Object-Annotation-Directive", "EXCLUDE"); err != nil {
		return err
	}
	check, err := writeConditions(r.Header)
	if err != nil {
		return err
	}
	if err := s3a.checkWrite(r, check); err != nil {
		return err
	}

	source, toItself, err := s3a.copySource(r)
	if err != nil {
		return err
	}
	// S3 wants to be told of a change, even if it is none.
	if toItself && !newMetadata && !newTags && algorithm == "" && r.Header.Get("X-Amz-Storage-Class") == "" {
		return errCopyToItself
	}
	if source.Size > maxPutSize {
		return errCopySourceTooLarge
	}
	headers, userMetadata := source.Headers, source.UserMetadata
	if newMetadata {
		if headers, userMetadata, err = requestMetadata(r.Header); err != nil {
			return err
		}
	}
	if algorithm == "" && source.Checksum != nil {
		algorithm = source.Checksum.Algorithm
	}
	algorithm = cmp.Or(algorithm, defaultChecksum)

	// The data can stay where it is if nothing changes that depends on it. The
	// copy of an object that was uploaded in parts has another ETag.
	if toItself && len(source.Parts) == 0 && source.Checksum != nil && source.Checksum.Algorithm == algorithm {
		object := *source
		object.LastModified = time.Now().UTC()
		object.Headers, object.UserMetadata = headers, userMetadata
		errReplaced := errors.New("the object has been replaced")
		err := s3a.metadata.PutObject(r.Context(), r.Bucket, r.Key, &object, func(current *ObjectMetadata) error {
			if current == nil || !slices.Equal(current.Chunks, source.Chunks) {
				return errReplaced // the chunks are garbage now
			}
			if check != nil {
				return check(current)
			}
			return nil
		})
		if err == nil {
			writeDocument(w, http.StatusOK, newCopyObjectResult(object.ETag, object.LastModified, object.Checksum))
		}
		if !errors.Is(err, errReplaced) {
			return err
		}
	}

	return s3a.writeWhenDone(w, r, func() (any, error) {
		copied, err := s3a.copyData(r, source, 0, source.Size, algorithm)
		if err != nil {
			return nil, err
		}
		if err := s3a.putStored(r, copied, headers, userMetadata, check); err != nil {
			return nil, err
		}
		return newCopyObjectResult(copied.ETag, copied.LastModified, copied.Checksum), nil
	})
}

// checkCopyHeaders refuses headers of a copy that are not known, like
// checkPutHeaders.
func checkCopyHeaders(h http.Header, known ...string) error {
	if err := checkPutHeaders(h, append(known, copySourceHeaders...)...); err != nil {
		return err
	}
	if h.Get("Range") != "" {
		return invalidArgument("Range is not supported in a copy")
	}
	for name := range h { // S3 computes the checksum of a copy and does not compare it
		if strings.HasPrefix(name, "X-Amz-Checksum-") && name != "X-Amz-Checksum-Algorithm" {
			return errNotImplemented
		}
	}
	return nil
}

// directive returns whether a header asks for the given value instead of COPY,
// which is the default.
func directive(h http.Header, name, other string) (bool, error) {
	switch h.Get(name) {
	case "", "COPY":
		return false, nil
	case other:
		return true, nil
	}
	return false, invalidArgument("Unknown value of " + strings.ToLower(name))
}

// copySource returns the object to copy, and whether the request copies it onto
// itself.
func (s3a *S3ApiServer) copySource(r *s3Request) (source *ObjectMetadata, toItself bool, err error) {
	bucket, key, err := parseCopySource(r.Header.Get("X-Amz-Copy-Source"))
	if err != nil {
		return nil, false, err
	}
	source, err = s3a.metadata.GetObject(r.Context(), bucket, key)
	if err != nil {
		return nil, false, err
	}
	return source, bucket == r.Bucket && key == r.Key, checkSourceConditions(r.Header, source)
}

// parseCopySource returns which object an x-amz-copy-source header names.
func parseCopySource(header string) (bucket, key string, err error) {
	path, query, hasQuery := strings.Cut(header, "?")
	if hasQuery && strings.HasPrefix(query, "versionId=") {
		return "", "", errNotImplemented
	}
	// Like in the path of a URL, a "+" is no space.
	path, err = url.PathUnescape(path)
	bucket, key, _ = strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if err != nil || hasQuery || bucket == "" || key == "" {
		return "", "", invalidArgument("Copy Source must mention the source bucket and key: sourcebucket/sourcekey")
	}
	if !validBucketName(bucket) {
		return "", "", errInvalidBucketName
	}
	if IsTableStorage(bucket) {
		return "", "", errMethodNotAllowed
	}
	return bucket, key, checkKey(key)
}

// checkSourceConditions checks the source of a copy against the
// x-amz-copy-source-if-* headers. They are like the If-* headers of a read, but
// there is only one status for a copy that is not made.
func checkSourceConditions(h http.Header, source *ObjectMetadata) error {
	conditions := make(http.Header)
	for _, name := range []string{"If-Match", "If-Modified-Since", "If-None-Match", "If-Unmodified-Since"} {
		if values := h.Values("X-Amz-Copy-Source-" + name); len(values) > 0 {
			conditions[name] = values
		}
	}
	if checkConditions(conditions, source) != http.StatusOK {
		return errPreconditionFailed
	}
	return nil
}

type copyPartResult struct {
	XMLName      xml.Name `xml:"CopyPartResult"`
	XMLNS        string   `xml:"xmlns,attr"`
	LastModified string
	ETag         string
	Checksum     *checksumElement
}

// UploadPartCopyHandler serves UploadPartCopy.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html
func (s3a *S3ApiServer) UploadPartCopyHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkCopyHeaders(r.Header, "X-Amz-Copy-Source-Range"); err != nil {
		return err
	}
	number, uploadID, upload, err := s3a.uploadOfPart(r)
	if err != nil {
		return err
	}
	source, _, err := s3a.copySource(r)
	if err != nil {
		return err
	}
	offset, length, err := parseCopyRange(r.Header.Get("X-Amz-Copy-Source-Range"), source.Size)
	if err != nil {
		return err
	}
	if length > maxPutSize {
		return errCopySourceTooLarge
	}
	return s3a.writeWhenDone(w, r, func() (any, error) {
		part, err := s3a.copyData(r, source, offset, length, cmp.Or(upload.ChecksumAlgorithm, defaultChecksum))
		if err != nil {
			return nil, err
		}
		part.Number = number
		if err := s3a.metadata.PutPart(r.Context(), r.Bucket, r.Key, uploadID, part); err != nil {
			s3a.discardRefused(r, part.Chunks, err)
			return nil, err
		}
		result := copyPartResult{XMLNS: xmlNamespace, LastModified: formatTime(part.LastModified), ETag: `"` + part.ETag + `"`}
		if upload.ChecksumAlgorithm != "" { // S3 does not mention one that was not chosen
			result.Checksum = new(newChecksumElement(part.Checksum))
		}
		return result, nil
	})
}

var copyRangeFormat = regexp.MustCompile(`^bytes=([0-9]+)-([0-9]+)$`)

// parseCopyRange returns which part of a source of the given size an
// x-amz-copy-source-range header asks for. Unlike a Range header, it must be
// valid and have both ends.
func parseCopyRange(header string, size int64) (offset, length int64, err error) {
	if header == "" {
		return 0, size, nil
	}
	ends := copyRangeFormat.FindStringSubmatch(header)
	if ends == nil {
		return 0, 0, invalidArgument("The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy")
	}
	if size <= minPartSize {
		return 0, 0, invalidRequest("The specified copy source is not supported as a byte-range copy source")
	}
	first, _ := parsePosition(ends[1])
	last, _ := parsePosition(ends[2])
	if first > last || last >= size {
		return 0, 0, invalidArgument(fmt.Sprintf("Range specified is not valid for source object of size: %d", size))
	}
	return first, last - first + 1, nil
}

// copyData stores part of the data of an object once more, with a checksum of
// the given algorithm.
func (s3a *S3ApiServer) copyData(r *s3Request, source *ObjectMetadata, offset, length int64, algorithm string) (*PartMetadata, error) {
	copied, err := s3a.storeData(r, &uploadedData{
		Reader:   s3a.volumes.reader(r.Context(), chunkRanges(source.Chunks, offset, length)),
		size:     length,
		checksum: &checksumVerifier{Hash: checksumAlgorithms[algorithm](), algorithm: algorithm},
	})
	if err != nil {
		return nil, err
	}
	// Data that is damaged must not get a new checksum that matches it.
	whole := length == source.Size
	want := source.partChecksum(offset, length)
	if whole {
		want = source.Checksum
	}
	if whole && len(source.Parts) == 0 && copied.ETag != source.ETag ||
		want != nil && want.kind() == fullObjectChecksum && want.Algorithm == algorithm && want.Value != copied.Checksum.Value {
		s3a.discardChunks(r, copied.Chunks)
		return nil, fmt.Errorf("the source with the ETag %s has other data: %s, %v", source.ETag, copied.ETag, *copied.Checksum)
	}
	return copied, nil
}
