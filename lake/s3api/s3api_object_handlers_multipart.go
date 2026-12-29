package s3api

import (
	"cmp"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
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
	xmlNamespace      = "http://s3.amazonaws.com/doc/2006-03-01/"
	maxPartNumber     = 10000
	maxListedParts    = 1000    // in one answer
	minPartSize       = 5 << 20 // except for the last part
	maxCompletionSize = 4 << 20 // enough for the longest checksums of all parts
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

// partNumber returns the number in the query.
func (r *s3Request) partNumber() (int, error) {
	number, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || number < 1 || number > maxPartNumber {
		return 0, invalidArgument("Part number must be an integer between 1 and 10000, inclusive")
	}
	return number, nil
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
	number, uploadID, upload, err := s3a.uploadOfPart(r)
	if err != nil {
		return err
	}
	algorithm := cmp.Or(upload.ChecksumAlgorithm, defaultChecksum)
	data, err := r.uploadedData(w, algorithm)
	if err != nil {
		return err
	}
	// The checksum of the object is made from those of the parts, so all need
	// the same algorithm. S3 insists on it only if the client has chosen one.
	var sum hash.Hash
	if data.checksum.algorithm != algorithm {
		if upload.ChecksumAlgorithm != "" {
			return checksumMismatch(algorithm, data.checksum.algorithm)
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
	if err := s3a.metadata.PutPart(r.Context(), r.Bucket, r.Key, uploadID, part); err != nil {
		s3a.discardRefused(r, part.Chunks, err)
		return err
	}
	w.Header().Set("ETag", `"`+part.ETag+`"`)
	w.Header().Set("x-amz-checksum-"+strings.ToLower(verified.Algorithm), verified.Value)
	w.WriteHeader(http.StatusOK)
	return nil
}

// uploadOfPart returns the part number in the query and the upload that the part
// is for.
func (s3a *S3ApiServer) uploadOfPart(r *s3Request) (number int, uploadID string, upload *UploadMetadata, err error) {
	if number, err = r.partNumber(); err != nil {
		return 0, "", nil, err
	}
	if uploadID, err = r.uploadID(); err != nil {
		return 0, "", nil, err
	}
	upload, err = s3a.metadata.GetUpload(r.Context(), r.Bucket, r.Key, uploadID)
	return number, uploadID, upload, err
}

// completeMultipartUpload is the body of a CompleteMultipartUpload request.
type completeMultipartUpload struct {
	XMLName xml.Name        `xml:"CompleteMultipartUpload"`
	Parts   []completedPart `xml:"Part"`
}

type completedPart struct {
	PartNumber int
	ETag       string
	Checksums  []checksumElement `xml:",any"`
}

// checksumElement is an element whose name depends on the algorithm, such as
// ChecksumCRC32.
type checksumElement struct {
	XMLName xml.Name
	Value   string `xml:",chardata"`
}

func newChecksumElement(checksum *Checksum) checksumElement {
	return checksumElement{xml.Name{Local: "Checksum" + checksum.Algorithm}, checksum.Value}
}

type completeMultipartUploadResult struct {
	XMLName      xml.Name `xml:"CompleteMultipartUploadResult"`
	XMLNS        string   `xml:"xmlns,attr"`
	Location     string
	Bucket       string
	Key          string
	ETag         string
	Checksum     checksumElement
	ChecksumType string
}

// CompleteMultipartUploadHandler serves CompleteMultipartUpload. It only writes
// metadata, so unlike S3, it knows the outcome before it has to answer.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
func (s3a *S3ApiServer) CompleteMultipartUploadHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkPutHeaders(r.Header, "X-Amz-Mp-Object-Size"); err != nil {
		return err
	}
	uploadID, err := r.uploadID()
	if err != nil {
		return err
	}
	check, err := writeConditions(r.Header)
	if err != nil {
		return err
	}
	body, err := r.readDocument(w, maxCompletionSize)
	if err != nil {
		return err
	}
	var request completeMultipartUpload
	if err := xml.Unmarshal(body, &request); err != nil || len(request.Parts) == 0 {
		return errMalformedXML
	}

	object, err := s3a.completeUpload(r, uploadID, request.Parts, check)
	if errors.Is(err, ErrNoSuchUpload) {
		// Clients try again if they did not get the answer.
		current, getErr := s3a.metadata.GetObject(r.Context(), r.Bucket, r.Key)
		if getErr == nil && current.UploadID == uploadID {
			object, err = current, nil
		} else if getErr != nil && !errors.Is(getErr, ErrNoSuchKey) {
			err = getErr
		}
	}
	if err != nil {
		return err
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	writeDocument(w, http.StatusOK, completeMultipartUploadResult{
		XMLNS:        xmlNamespace,
		Location:     scheme + "://" + r.Host + r.URL.EscapedPath(),
		Bucket:       r.Bucket,
		Key:          r.Key,
		ETag:         `"` + object.ETag + `"`,
		Checksum:     newChecksumElement(object.Checksum),
		ChecksumType: object.Checksum.kind(),
	})
	return nil
}

// completeUpload makes an object of the listed parts of an upload.
func (s3a *S3ApiServer) completeUpload(r *s3Request, uploadID string, list []completedPart, check func(*ObjectMetadata) error) (*ObjectMetadata, error) {
	upload, err := s3a.metadata.GetUpload(r.Context(), r.Bucket, r.Key, uploadID)
	if err != nil {
		return nil, err
	}
	var object *ObjectMetadata
	err = s3a.metadata.CompleteUpload(r.Context(), r.Bucket, r.Key, uploadID, func(parts []*PartMetadata, current *ObjectMetadata) (*ObjectMetadata, error) {
		if check != nil {
			if err := check(current); err != nil {
				return nil, err
			}
		}
		used, err := selectParts(upload, parts, list)
		if err != nil {
			return nil, err
		}
		object, err = joinParts(r.Header, upload, used)
		if err != nil {
			return nil, err
		}
		object.UploadID = uploadID
		return object, nil
	})
	if err != nil {
		return nil, err
	}
	return object, nil
}

// selectParts returns the parts of an upload that the client lists, if they are
// what it thinks they are.
func selectParts(upload *UploadMetadata, parts []*PartMetadata, list []completedPart) ([]*PartMetadata, error) {
	for i := range list[1:] {
		if list[i].PartNumber >= list[i+1].PartNumber {
			return nil, errInvalidPartOrder
		}
	}
	used := make([]*PartMetadata, 0, len(list))
	for i, want := range list {
		n, ok := slices.BinarySearchFunc(parts, want.PartNumber, func(part *PartMetadata, number int) int { return part.Number - number })
		if !ok || strings.Trim(want.ETag, `"`) != parts[n].ETag {
			return nil, errInvalidPart
		}
		part := parts[n]
		if i < len(list)-1 && part.Size < minPartSize {
			return nil, errEntityTooSmall
		}
		used = append(used, part)
		checksum := "" // S3 ignores those with an algorithm that was not chosen
		for _, element := range want.Checksums {
			if element.XMLName.Local == "Checksum"+upload.ChecksumAlgorithm {
				checksum = element.Value
			}
		}
		if checksum == "" && upload.ChecksumType == compositeChecksum {
			return nil, invalidRequest(fmt.Sprintf("The upload was created using a %s checksum. The complete request must include the checksum for each part. It was missing for part %d in the request.", strings.ToLower(upload.ChecksumAlgorithm), part.Number))
		}
		if checksum != "" && checksum != part.Checksum.Value {
			return nil, &s3Error{errBadDigest.Code, fmt.Sprintf("The %s you specified for part %d did not match what we received.", upload.ChecksumAlgorithm, part.Number), errBadDigest.Status}
		}
	}
	return used, nil
}

// joinParts returns the object that the parts make up, if it is what the client
// says in the headers of its request.
func joinParts(h http.Header, upload *UploadMetadata, parts []*PartMetadata) (*ObjectMetadata, error) {
	object := &ObjectMetadata{
		LastModified: time.Now().UTC(),
		Headers:      upload.Headers,
		UserMetadata: upload.UserMetadata,
	}
	etags := md5.New()
	for _, part := range parts {
		object.Size += part.Size
		object.Chunks = append(object.Chunks, part.Chunks...)
		object.Parts = append(object.Parts, ObjectPart{part.Number, part.Size, part.Checksum.Value})
		etag, err := hex.DecodeString(part.ETag)
		if err != nil {
			return nil, fmt.Errorf("part %d has the ETag %q", part.Number, part.ETag)
		}
		etags.Write(etag)
	}
	object.ETag = fmt.Sprintf("%x-%d", etags.Sum(nil), len(parts))
	if len(object.Chunks) > maxObjectChunks {
		return nil, errEntityTooLarge
	}
	if size := h.Get("X-Amz-Mp-Object-Size"); size != "" && size != strconv.FormatInt(object.Size, 10) {
		return nil, invalidRequest("The provided 'x-amz-mp-object-size' header does not match what was computed.")
	}
	var err error
	if object.Checksum, err = joinChecksums(upload, parts); err != nil {
		return nil, err
	}
	return object, checkObjectChecksum(h, upload, object.Checksum)
}

// joinChecksums returns the checksum of an object from those of its parts.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
func joinChecksums(upload *UploadMetadata, parts []*PartMetadata) (*Checksum, error) {
	if upload.ChecksumType != compositeChecksum {
		algorithm := cmp.Or(upload.ChecksumAlgorithm, defaultChecksum)
		value, err := combineCRCs(algorithm, parts)
		return &Checksum{Algorithm: algorithm, Value: value}, err
	}
	sum := checksumAlgorithms[upload.ChecksumAlgorithm]()
	for i, part := range parts {
		if part.Number != i+1 {
			// S3 has this status and code for it too.
			return nil, &s3Error{errInternalError.Code, "With a composite checksum, part numbers must be consecutive and begin with 1.", errInternalError.Status}
		}
		value, err := base64.StdEncoding.DecodeString(part.Checksum.Value)
		if err != nil {
			return nil, fmt.Errorf("checksum of part %d: %w", part.Number, err)
		}
		sum.Write(value)
	}
	value := base64.StdEncoding.EncodeToString(sum.Sum(nil))
	return &Checksum{Algorithm: upload.ChecksumAlgorithm, Value: fmt.Sprintf("%s-%d", value, len(parts))}, nil
}

// checkObjectChecksum compares the checksum of an object with the one in the
// headers of the request, if any.
func checkObjectChecksum(h http.Header, upload *UploadMetadata, checksum *Checksum) error {
	if kind := h.Get("X-Amz-Checksum-Type"); kind != "" && !strings.EqualFold(kind, checksum.kind()) {
		return &s3Error{errBadDigest.Code, "The checksum type you specified is not that of the upload.", errBadDigest.Status}
	}
	sent, err := headerChecksum(h)
	if err != nil || sent == nil {
		return err
	}
	if sent.Algorithm != checksum.Algorithm {
		if upload.ChecksumAlgorithm == "" && slices.Contains([]string{"CRC32", "CRC32C", "SHA1", "SHA256"}, sent.Algorithm) {
			return nil // S3 accepts these without a look at them
		}
		return checksumMismatch(checksum.Algorithm, sent.Algorithm)
	}
	value, _, _ := strings.Cut(checksum.Value, "-")
	if sent.Value != checksum.Value && sent.Value != value {
		return &s3Error{errBadDigest.Code, "The " + checksum.Algorithm + " you specified did not match the calculated checksum.", errBadDigest.Status}
	}
	return nil
}

func checksumMismatch(want, got string) error {
	return invalidRequest("Checksum Type mismatch occurred, expected checksum Type: " + strings.ToLower(want) + ", actual checksum Type: " + strings.ToLower(got))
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
	if err := s3a.metadata.AbortUpload(r.Context(), r.Bucket, r.Key, uploadID); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type listPartsResult struct {
	XMLName              xml.Name `xml:"ListPartsResult"`
	XMLNS                string   `xml:"xmlns,attr"`
	Bucket               string
	Key                  string
	UploadID             string `xml:"UploadId"`
	StorageClass         string
	PartNumberMarker     int
	NextPartNumberMarker int
	MaxParts             int
	IsTruncated          bool
	ChecksumAlgorithm    string       `xml:",omitempty"`
	ChecksumType         string       `xml:",omitempty"`
	Parts                []listedPart `xml:"Part"`
}

type listedPart struct {
	PartNumber   int
	LastModified string
	ETag         string
	Size         int64
	Checksum     checksumElement
}

// ListPartsHandler serves ListParts. There are no accounts yet, so it leaves out
// who owns the upload.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html
func (s3a *S3ApiServer) ListPartsHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkReadHeaders(r.Header); err != nil {
		return err
	}
	uploadID, err := r.uploadID()
	if err != nil {
		return err
	}
	limit, err := r.queryNumber("max-parts", maxListedParts)
	if err != nil {
		return err
	}
	after, err := r.queryNumber("part-number-marker", 0)
	if err != nil {
		return err
	}
	limit = min(limit, maxListedParts)
	upload, err := s3a.metadata.GetUpload(r.Context(), r.Bucket, r.Key, uploadID)
	if err != nil {
		return err
	}
	// One more tells whether there are more.
	parts, err := s3a.metadata.ListParts(r.Context(), r.Bucket, r.Key, uploadID, after, limit+1)
	if err != nil {
		return err
	}
	result := listPartsResult{
		XMLNS:                xmlNamespace,
		Bucket:               r.Bucket,
		Key:                  r.Key,
		UploadID:             uploadID,
		StorageClass:         "STANDARD",
		PartNumberMarker:     after,
		NextPartNumberMarker: after,
		MaxParts:             limit,
		IsTruncated:          len(parts) > limit && limit > 0,
		ChecksumAlgorithm:    upload.ChecksumAlgorithm,
		ChecksumType:         upload.ChecksumType,
	}
	for _, part := range parts[:min(limit, len(parts))] {
		result.NextPartNumberMarker = part.Number
		result.Parts = append(result.Parts, listedPart{
			PartNumber:   part.Number,
			LastModified: formatTime(part.LastModified),
			ETag:         `"` + part.ETag + `"`,
			Size:         part.Size,
			Checksum:     newChecksumElement(part.Checksum),
		})
	}
	writeDocument(w, http.StatusOK, result)
	return nil
}

type listMultipartUploadsResult struct {
	XMLName            xml.Name `xml:"ListMultipartUploadsResult"`
	XMLNS              string   `xml:"xmlns,attr"`
	Bucket             string
	KeyMarker          string
	UploadIDMarker     string `xml:"UploadIdMarker"`
	NextKeyMarker      string `xml:",omitempty"`
	NextUploadIDMarker string `xml:"NextUploadIdMarker,omitempty"`
	Prefix             string
	Delimiter          string `xml:",omitempty"`
	MaxUploads         int
	EncodingType       string `xml:",omitempty"`
	IsTruncated        bool
	Uploads            []listedUpload `xml:"Upload"`
	CommonPrefixes     []commonPrefix
}

type listedUpload struct {
	Key               string
	UploadID          string `xml:"UploadId"`
	Initiated         string
	StorageClass      string
	ChecksumAlgorithm string `xml:",omitempty"`
	ChecksumType      string `xml:",omitempty"`
}

// ListMultipartUploadsHandler serves ListMultipartUploads. Like ListPartsHandler,
// it leaves out who owns the uploads. Those of one key are in the order in which
// they began, because their IDs are.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
func (s3a *S3ApiServer) ListMultipartUploadsHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkReadHeaders(r.Header); err != nil {
		return err
	}
	args, err := r.listArguments("key-marker", "max-uploads")
	if err != nil {
		return err
	}
	if args.Limit == 0 {
		return invalidArgument("Argument max-uploads must be an integer from 1 to 1000")
	}
	afterID := ""
	if args.After != "" { // S3 ignores the upload ID on its own
		afterID = r.URL.Query().Get("upload-id-marker")
	}
	if afterID != "" && !uploadIDFormat.MatchString(afterID) {
		return invalidArgument("Invalid uploadId marker")
	}
	query := args.ListQuery
	query.Limit++ // to see whether there are more
	uploads, err := s3a.metadata.ListUploads(r.Context(), r.Bucket, query, afterID)
	if err != nil {
		return err
	}
	result := listMultipartUploadsResult{
		XMLNS:          xmlNamespace,
		Bucket:         r.Bucket,
		KeyMarker:      args.encode(args.After),
		UploadIDMarker: afterID,
		Prefix:         args.encode(args.Prefix),
		Delimiter:      args.encode(args.Delimiter),
		MaxUploads:     args.Limit,
		EncodingType:   args.encodingType,
	}
	if len(uploads) > args.Limit {
		uploads = uploads[:args.Limit]
		last := uploads[args.Limit-1]
		result.IsTruncated = true
		result.NextKeyMarker = args.encode(last.Key)
		result.NextUploadIDMarker = last.UploadID
	}
	for _, upload := range uploads {
		if upload.CommonPrefix {
			result.CommonPrefixes = append(result.CommonPrefixes, commonPrefix{args.encode(upload.Key)})
			continue
		}
		result.Uploads = append(result.Uploads, listedUpload{
			Key:               args.encode(upload.Key),
			UploadID:          upload.UploadID,
			Initiated:         formatTime(upload.Initiated),
			StorageClass:      "STANDARD",
			ChecksumAlgorithm: upload.ChecksumAlgorithm,
			ChecksumType:      upload.ChecksumType,
		})
	}
	writeDocument(w, http.StatusOK, result)
	return nil
}

// queryNumber returns a number in the query that is not negative.
func (r *s3Request) queryNumber(name string, missing int) (int, error) {
	value := r.URL.Query().Get(name)
	if value == "" {
		return missing, nil
	}
	n, err := strconv.ParseUint(value, 10, 31)
	if err != nil {
		return 0, invalidArgument("Provided " + name + " not an integer or within integer range")
	}
	return int(n), nil
}
