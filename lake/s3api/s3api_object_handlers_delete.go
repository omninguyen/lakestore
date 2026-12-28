package s3api

import "net/http"

// DeleteObjectHandler serves DeleteObject. The data of the object is deleted
// later, see deleteGarbage.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
func (s3a *S3ApiServer) DeleteObjectHandler(w http.ResponseWriter, r *s3Request) error {
	check, err := deleteConditions(r.Header)
	if err != nil {
		return err
	}
	if err := s3a.metadata.DeleteObject(r.Context(), r.Bucket, r.Key, check); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// deleteConditions checks the headers of a request that deletes an object. It
// returns a function that checks the current object, or nil if any can be
// deleted.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html
func deleteConditions(h http.Header) (func(current *ObjectMetadata) error, error) {
	// Without object lock, there is no retention to bypass.
	if err := checkPutHeaders(h, "X-Amz-Bypass-Governance-Retention"); err != nil {
		return nil, err
	}
	if h.Get("If-None-Match") != "" {
		return nil, errNotImplemented
	}
	return writeConditions(h)
}
