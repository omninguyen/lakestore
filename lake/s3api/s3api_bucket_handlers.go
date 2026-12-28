package s3api

import (
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strings"
)

const defaultRegion = "us-east-1"

// createBucketConfiguration is the body of a CreateBucket request.
type createBucketConfiguration struct {
	XMLName            xml.Name  `xml:"CreateBucketConfiguration"`
	LocationConstraint string    `xml:"LocationConstraint"`
	Location           *struct{} `xml:"Location"`
	Bucket             *struct{} `xml:"Bucket"`
	Tags               *struct{} `xml:"Tags"`
}

// CreateBucketHandler serves CreateBucket. Buckets are private, and ACLs are
// disabled, which is the default of S3.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html
func (s3a *S3ApiServer) CreateBucketHandler(w http.ResponseWriter, r *s3Request) error {
	if reservedBucketName(r.Bucket) {
		return errInvalidBucketName
	}
	for name, supported := range map[string]string{
		"X-Amz-Acl":                        "private",
		"X-Amz-Bucket-Namespace":           "global",
		"X-Amz-Bucket-Object-Lock-Enabled": "false",
		"X-Amz-Object-Ownership":           "BucketOwnerEnforced",
	} {
		if value := r.Header.Get(name); value != "" && !strings.EqualFold(value, supported) {
			return errNotImplemented
		}
	}
	if hasHeaderPrefix(r.Header, "X-Amz-Grant-") {
		return errNotImplemented
	}

	body, err := r.readDocument(w)
	if err != nil {
		return err
	}
	var config createBucketConfiguration
	if len(body) > 0 {
		if err := xml.Unmarshal(body, &config); err != nil {
			return errMalformedXML
		}
	}
	if config.Location != nil || config.Bucket != nil || config.Tags != nil {
		return errNotImplemented
	}
	if config.LocationConstraint != "" && config.LocationConstraint != s3a.region {
		return errInvalidLocationConstraint
	}

	err = s3a.metadata.CreateBucket(r.Context(), r.Bucket)
	if err != nil && !(s3a.region == defaultRegion && errors.Is(err, ErrBucketAlreadyOwnedByYou)) {
		return err // in the default region, S3 accepts a bucket that exists
	}
	w.Header().Set("Location", "/"+r.Bucket)
	w.WriteHeader(http.StatusOK)
	return nil
}

// reservedBucketName reports whether AWS does not let users create buckets with
// this name.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
func reservedBucketName(name string) bool {
	for _, prefix := range []string{"xn--", "sthree-", "amzn-s3-demo-"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	for _, suffix := range []string{"-s3alias", "--ol-s3", ".mrap", "--x-s3", "--table-s3", "-an"} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

func hasHeaderPrefix(h http.Header, prefix string) bool {
	for name := range h {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

const maxDocumentSize = 64 << 10

// readDocument reads the XML document in the request body.
func (r *s3Request) readDocument(w http.ResponseWriter) ([]byte, error) {
	body, err := r.verifiedBody(w)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(body, maxDocumentSize+1))
	if err == nil && len(data) > maxDocumentSize {
		return nil, errMalformedXML
	}
	return data, err
}
