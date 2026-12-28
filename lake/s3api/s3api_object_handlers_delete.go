package s3api

import (
	"bytes"
	"crypto/md5"
	"encoding/xml"
	"errors"
	"net/http"
	"sync"
)

const (
	maxDeletedObjects = 1000 // in one request
	// maxDeletionSize has room for as many keys of 1024 bytes, each of which
	// XML can turn into six.
	maxDeletionSize      = 8 << 20
	parallelObjectDelete = 32 // for one request
)

// DeleteObjectHandler serves DeleteObject. The data of the object is deleted
// later, see deleteGarbage.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
func (s3a *S3ApiServer) DeleteObjectHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkDeleteHeaders(r.Header); err != nil {
		return err
	}
	check, err := writeConditions(r.Header)
	if err != nil {
		return err
	}
	if err := s3a.metadata.DeleteObject(r.Context(), r.Bucket, r.Key, check); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func checkDeleteHeaders(h http.Header) error {
	if h.Get("If-None-Match") != "" {
		return errNotImplemented // S3 only has If-Match here
	}
	// Without object lock, there is no retention to bypass.
	return checkPutHeaders(h, "X-Amz-Bypass-Governance-Retention")
}

// deleteObjectsRequest is the body of a DeleteObjects request.
type deleteObjectsRequest struct {
	XMLName xml.Name           `xml:"Delete"`
	Objects []objectIdentifier `xml:"Object"`
	Quiet   bool
}

type objectIdentifier struct {
	Key       string
	ETag      *string
	VersionID string `xml:"VersionId"`

	// Only for directory buckets.
	LastModifiedTime *string
	Size             *string
}

type deleteObjectsResult struct {
	XMLName xml.Name `xml:"DeleteResult"`
	XMLNS   string   `xml:"xmlns,attr"`
	Deleted []deletedObject
	Error   []deleteError
}

type deletedObject struct {
	Key string
}

type deleteError struct {
	Key     string
	Code    string
	Message string
}

// DeleteObjectsHandler serves DeleteObjects. Each object is deleted on its own,
// so some may be when others cannot be.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
func (s3a *S3ApiServer) DeleteObjectsHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkDeleteHeaders(r.Header); err != nil {
		return err
	}
	if r.Header.Get("If-Match") != "" {
		return errNotImplemented // the conditions are in the body
	}
	request, err := r.deleteObjectsRequest(w)
	if err != nil {
		return err
	}

	errs := make([]error, len(request.Objects))
	slots := make(chan struct{}, parallelObjectDelete)
	var wg sync.WaitGroup
	for i, object := range request.Objects {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			errs[i] = s3a.deleteObject(r, object)
		})
	}
	wg.Wait()

	result := deleteObjectsResult{XMLNS: xmlNamespace}
	for i, object := range request.Objects {
		err := errs[i]
		if err == nil {
			if !request.Quiet {
				result.Deleted = append(result.Deleted, deletedObject{object.Key})
			}
			continue
		}
		if errors.Is(err, ErrNoSuchBucket) {
			return err
		}
		apiErr := new(s3Error)
		if !errors.As(err, &apiErr) {
			s3a.log.Error("cannot delete an object", "request_id", r.ID, "key", object.Key, "error", err)
			apiErr = errInternalError
		}
		result.Error = append(result.Error, deleteError{object.Key, apiErr.Code, apiErr.Message})
	}
	writeDocument(w, http.StatusOK, result)
	return nil
}

func (r *s3Request) deleteObjectsRequest(w http.ResponseWriter) (*deleteObjectsRequest, error) {
	sum, err := requestMD5(r.Header)
	if err != nil {
		return nil, err
	}
	checksum, err := newChecksumVerifier(r.Header, defaultChecksum)
	if err != nil {
		return nil, err
	}
	if sum == nil && checksum.want == "" {
		return nil, errMissingChecksum
	}
	body, err := r.readDocument(w, maxDeletionSize)
	if err != nil {
		return nil, err
	}
	if got := md5.Sum(body); sum != nil && !bytes.Equal(sum, got[:]) {
		return nil, errBadDigest
	}
	checksum.Write(body)
	if _, err := checksum.verify(nil); err != nil {
		return nil, err
	}
	if len(body) == 0 {
		return nil, errMissingRequestBody
	}

	request := new(deleteObjectsRequest)
	if err := xml.Unmarshal(body, request); err != nil || len(request.Objects) == 0 || len(request.Objects) > maxDeletedObjects {
		return nil, errMalformedXML
	}
	for _, object := range request.Objects {
		if object.Key == "" {
			return nil, errMalformedXML
		}
	}
	return request, nil
}

// deleteObject deletes one of the objects in a DeleteObjects request.
func (s3a *S3ApiServer) deleteObject(r *s3Request, object objectIdentifier) error {
	if err := checkKey(object.Key); err != nil {
		return err
	}
	if object.VersionID != "" || object.LastModifiedTime != nil || object.Size != nil {
		return errNotImplemented
	}
	conditions := make(http.Header)
	if object.ETag != nil {
		conditions.Set("If-Match", *object.ETag)
	}
	check, err := writeConditions(conditions)
	if err != nil {
		return err
	}
	return s3a.metadata.DeleteObject(r.Context(), r.Bucket, object.Key, check)
}
