package s3api

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// s3Error is an S3 API error.
type s3Error struct {
	Code    string
	Message string
	Status  int
}

func (e *s3Error) Error() string { return e.Code + ": " + e.Message }

// Codes and statuses are those of the S3 API reference, and so are the
// messages unless there is something more specific to say:
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_Error.html
var (
	errAccessControlListNotSupported = &s3Error{"AccessControlListNotSupported", "The bucket does not allow ACLs.", http.StatusBadRequest}
	errBadDigest                     = &s3Error{"BadDigest", "The Content-MD5 you specified did not match what we received.", http.StatusBadRequest}
	ErrBucketAlreadyOwnedByYou       = &s3Error{"BucketAlreadyOwnedByYou", "The bucket you tried to create already exists, and you own it.", http.StatusConflict}
	ErrBucketNotEmpty                = &s3Error{"BucketNotEmpty", "The bucket you tried to delete is not empty.", http.StatusConflict}
	errContentSHA256Mismatch         = &s3Error{"XAmzContentSHA256Mismatch", "The provided 'x-amz-content-sha256' header does not match what was computed.", http.StatusBadRequest}
	errCopySourceTooLarge            = &s3Error{"InvalidRequest", "The specified copy source is larger than the maximum allowable size for a copy source: 5368709120", http.StatusBadRequest}
	errCopyToItself                  = &s3Error{"InvalidRequest", "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.", http.StatusBadRequest}
	errEntityTooSmall                = &s3Error{"EntityTooSmall", "Your proposed upload is smaller than the minimum allowed object size. Each part must be at least 5 MB in size, except the last part.", http.StatusBadRequest}
	errEntityTooLarge                = &s3Error{"EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", http.StatusBadRequest}
	errIncompleteBody                = &s3Error{"IncompleteBody", "You did not provide the number of bytes specified by the Content-Length HTTP header.", http.StatusBadRequest}
	errInternalError                 = &s3Error{"InternalError", "We encountered an internal error. Please try again.", http.StatusInternalServerError}
	errInvalidBucketName             = &s3Error{"InvalidBucketName", "The specified bucket is not valid.", http.StatusBadRequest}
	errInvalidURI                    = &s3Error{"InvalidURI", "Couldn't parse the specified URI.", http.StatusBadRequest}
	errInvalidContentSHA256          = &s3Error{"InvalidArgument", "x-amz-content-sha256 must be UNSIGNED-PAYLOAD or a valid sha256 value.", http.StatusBadRequest}
	errInvalidDigest                 = &s3Error{"InvalidDigest", "The Content-MD5 you specified is not valid.", http.StatusBadRequest}
	errInvalidLocationConstraint     = &s3Error{"InvalidLocationConstraint", "The specified location constraint is not valid.", http.StatusBadRequest}
	errInvalidPart                   = &s3Error{"InvalidPart", "One or more of the specified parts could not be found. The part might not have been uploaded, or the specified entity tag might not have matched the part's entity tag.", http.StatusBadRequest}
	errInvalidPartOrder              = &s3Error{"InvalidPartOrder", "The list of parts was not in ascending order. The parts list must be specified in order by part number.", http.StatusBadRequest}
	errInvalidPartNumber             = &s3Error{"InvalidPartNumber", "The requested partnumber is not satisfiable.", http.StatusRequestedRangeNotSatisfiable}
	errInvalidRange                  = &s3Error{"InvalidRange", "The requested range cannot be satisfied.", http.StatusRequestedRangeNotSatisfiable}
	errInvalidStorageClass           = &s3Error{"InvalidStorageClass", "The storage class you specified is not valid.", http.StatusBadRequest}
	errKeyTooLong                    = &s3Error{"KeyTooLongError", "Your key is too long.", http.StatusBadRequest}
	errMalformedXML                  = &s3Error{"MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema.", http.StatusBadRequest}
	errMetadataTooLarge              = &s3Error{"MetadataTooLarge", "Your metadata headers exceed the maximum allowed metadata size.", http.StatusBadRequest}
	errMethodNotAllowed              = &s3Error{"MethodNotAllowed", "The specified method is not allowed against this resource.", http.StatusMethodNotAllowed}
	errMissingChecksum               = &s3Error{"InvalidRequest", "Missing required header for this request: Content-MD5 OR x-amz-checksum-*", http.StatusBadRequest}
	errMissingContentLength          = &s3Error{"MissingContentLength", "You must provide the Content-Length HTTP header.", http.StatusLengthRequired}
	errMissingRequestBody            = &s3Error{"MissingRequestBodyError", "Request body is empty.", http.StatusBadRequest}
	ErrNoSuchBucket                  = &s3Error{"NoSuchBucket", "The specified bucket does not exist.", http.StatusNotFound}
	ErrNoSuchKey                     = &s3Error{"NoSuchKey", "The specified key does not exist.", http.StatusNotFound}
	ErrNoSuchUpload                  = &s3Error{"NoSuchUpload", "The specified multipart upload does not exist. The upload ID might be invalid, or the multipart upload might have been aborted or completed.", http.StatusNotFound}
	errNotImplemented                = &s3Error{"NotImplemented", "A header you provided implies functionality that is not implemented.", http.StatusNotImplemented}
	errPreconditionFailed            = &s3Error{"PreconditionFailed", "At least one of the preconditions you specified did not hold.", http.StatusPreconditionFailed}
	errRequestTimeout                = &s3Error{"RequestTimeout", "Your socket connection to the server was not read from or written to within the timeout period.", http.StatusBadRequest}
	errServiceUnavailable            = &s3Error{"ServiceUnavailable", "Service is unable to handle request.", http.StatusServiceUnavailable}
	errSlowDown                      = &s3Error{"SlowDown", "Reduce your request rate.", http.StatusServiceUnavailable}
)

// Errors in the encoding of a body. S3 has them, but does not document them.
var (
	errInvalidChunkSize = &s3Error{"InvalidChunkSizeError", "Only the last chunk is allowed to have a size less than 8192 bytes.", http.StatusForbidden}
	errMalformedChunk   = &s3Error{"InvalidRequest", "The aws-chunked encoding of the body is not well-formed.", http.StatusBadRequest}
	errMalformedTrailer = &s3Error{"MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema.", http.StatusBadRequest}
)

func invalidArgument(message string) *s3Error {
	return &s3Error{"InvalidArgument", message, http.StatusBadRequest}
}

func invalidRequest(message string) *s3Error {
	return &s3Error{"InvalidRequest", message, http.StatusBadRequest}
}

// Authentication errors.
var (
	errAccessDenied                 = &s3Error{"AccessDenied", "Access Denied", http.StatusForbidden}
	errRequestExpired               = &s3Error{"AccessDenied", "Request has expired", http.StatusForbidden}
	errHeadersNotSigned             = &s3Error{"AccessDenied", "There were headers present in the request which were not signed", http.StatusForbidden}
	errInvalidAccessKeyID           = &s3Error{"InvalidAccessKeyId", "The AWS access key ID you provided does not exist in our records.", http.StatusForbidden}
	errSignatureDoesNotMatch        = &s3Error{"SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided. Check your AWS secret access key and signing method.", http.StatusForbidden}
	errRequestTimeTooSkewed         = &s3Error{"RequestTimeTooSkewed", "The difference between the request time and the server's time is too large.", http.StatusForbidden}
	errAuthorizationHeaderMalformed = &s3Error{"AuthorizationHeaderMalformed", "The authorization header you provided is invalid.", http.StatusBadRequest}
	errMissingSecurityHeader        = &s3Error{"MissingSecurityHeader", "Your request is missing a required header: x-amz-content-sha256", http.StatusBadRequest}
	errMissingDate                  = &s3Error{"MissingSecurityHeader", "Your request is missing a required header: a valid x-amz-date or date", http.StatusBadRequest}
	errInvalidToken                 = &s3Error{"InvalidToken", "The provided token is malformed or otherwise invalid.", http.StatusBadRequest}
	errUnsupportedAuth              = &s3Error{"InvalidRequest", "Please use AWS4-HMAC-SHA256.", http.StatusBadRequest}
	errMultipleAuth                 = &s3Error{"InvalidArgument", "Only one auth mechanism allowed", http.StatusBadRequest}

	// Not in the list of the API reference; SeaweedFS uses it too.
	errAuthorizationQueryParameters = &s3Error{"AuthorizationQueryParametersError", "The X-Amz-Algorithm, X-Amz-Credential, X-Amz-Date, X-Amz-Expires, X-Amz-SignedHeaders and X-Amz-Signature parameters must all be present and valid, and X-Amz-Expires must be from 1 to 604800 seconds.", http.StatusBadRequest}
)

// wrongRegion says which region to sign for, as that is easy to get wrong.
func wrongRegion(presigned bool, got, want string) *s3Error {
	e := *errAuthorizationHeaderMalformed
	if presigned {
		e = *errAuthorizationQueryParameters
	}
	e.Message = fmt.Sprintf("The credential is for region %q; expecting %q", got, want)
	return &e
}

// errorResponse is the body of an S3 error response.
type errorResponse struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string
	Message   string
	Resource  string
	RequestID string `xml:"RequestId"`
}

func newErrorResponse(r *s3Request, e *s3Error) errorResponse {
	return errorResponse{Code: e.Code, Message: e.Message, Resource: r.URL.Path, RequestID: r.ID}
}

func writeError(w http.ResponseWriter, r *s3Request, e *s3Error) {
	// Drop headers a handler set for the object it meant to send. It sets
	// Content-Range for an error only: it says how large the object is.
	h := w.Header()
	for _, name := range []string{"Accept-Ranges", "Cache-Control", "Content-Disposition", "Content-Encoding", "Content-Language", "Content-Length", "Content-Type", "ETag", "Expires", "Last-Modified"} {
		h.Del(name)
	}
	if r.Method == http.MethodHead { // errors to HEAD have no body
		w.WriteHeader(e.Status)
		return
	}
	writeDocument(w, e.Status, newErrorResponse(r, e))
}

// writeDocument sends an XML document. Its type describes the elements.
func writeDocument(w http.ResponseWriter, status int, document any) {
	body, err := xml.Marshal(document)
	if err != nil {
		panic(err)
	}
	body = append([]byte(xml.Header), body...)
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	w.Write(body)
}

// formatTime returns a time as it is in XML documents.
func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}
