package s3api

import (
	"encoding/xml"
	"net/http"
	"strconv"
)

// s3Error is an S3 API error.
type s3Error struct {
	Code    string
	Message string
	Status  int
}

func (e *s3Error) Error() string { return e.Code + ": " + e.Message }

// Codes, messages and statuses are those of the S3 API reference:
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_Error.html
var (
	errInternalError     = &s3Error{"InternalError", "We encountered an internal error. Please try again.", http.StatusInternalServerError}
	errInvalidBucketName = &s3Error{"InvalidBucketName", "The specified bucket is not valid.", http.StatusBadRequest}
	errInvalidURI        = &s3Error{"InvalidURI", "Couldn't parse the specified URI.", http.StatusBadRequest}
	errKeyTooLong        = &s3Error{"KeyTooLongError", "Your key is too long.", http.StatusBadRequest}
	errNotImplemented    = &s3Error{"NotImplemented", "A header you provided implies functionality that is not implemented.", http.StatusNotImplemented}
)

// errorResponse is the body of an S3 error response.
type errorResponse struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string
	Message   string
	Resource  string
	RequestID string `xml:"RequestId"`
}

func writeError(w http.ResponseWriter, r *s3Request, e *s3Error) {
	// Drop headers a handler set for the object it meant to send.
	h := w.Header()
	for _, name := range []string{"Accept-Ranges", "Cache-Control", "Content-Disposition", "Content-Encoding", "Content-Language", "Content-Length", "Content-Range", "Content-Type", "ETag", "Expires", "Last-Modified"} {
		h.Del(name)
	}
	if r.Method == http.MethodHead { // errors to HEAD have no body
		w.WriteHeader(e.Status)
		return
	}
	body, err := xml.Marshal(errorResponse{Code: e.Code, Message: e.Message, Resource: r.URL.Path, RequestID: r.ID})
	if err != nil {
		w.WriteHeader(e.Status)
		return
	}
	body = append([]byte(xml.Header), body...)
	h.Set("Content-Type", "application/xml")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(e.Status)
	w.Write(body)
}
