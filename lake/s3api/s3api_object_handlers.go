package s3api

import "net/http"

// GetObjectHandler serves GetObject. It is a placeholder until the gateway has
// somewhere to look up which volume holds an object.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
func (s3a *S3ApiServer) GetObjectHandler(w http.ResponseWriter, r *s3Request) error {
	return errNotImplemented
}
