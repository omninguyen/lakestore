package s3api

import (
	"encoding/xml"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"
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

	body, err := r.readDocument(w, 64<<10)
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

// DeleteBucketHandler serves DeleteBucket. Multipart uploads in progress do not
// keep a bucket: the API reference says so of objects, and of uploads only in
// directory buckets.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html
func (s3a *S3ApiServer) DeleteBucketHandler(w http.ResponseWriter, r *s3Request) error {
	if err := checkPutHeaders(r.Header); err != nil {
		return err
	}
	if err := s3a.metadata.DeleteBucket(r.Context(), r.Bucket); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// HeadBucketHandler serves HeadBucket.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html
func (s3a *S3ApiServer) HeadBucketHandler(w http.ResponseWriter, r *s3Request) error {
	if err := s3a.checkBucket(r); err != nil {
		return err
	}
	w.Header().Set("x-amz-bucket-region", s3a.region)
	w.Header().Set("x-amz-access-point-alias", "false")
	w.WriteHeader(http.StatusOK)
	return nil
}

// locationConstraint is the result of GetBucketLocation. It is empty in the
// default region.
type locationConstraint struct {
	XMLName xml.Name `xml:"LocationConstraint"`
	XMLNS   string   `xml:"xmlns,attr"`
	Region  string   `xml:",chardata"`
}

// GetBucketLocationHandler serves GetBucketLocation.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLocation.html
func (s3a *S3ApiServer) GetBucketLocationHandler(w http.ResponseWriter, r *s3Request) error {
	if err := s3a.checkBucket(r); err != nil {
		return err
	}
	result := locationConstraint{XMLNS: xmlNamespace}
	if s3a.region != defaultRegion {
		result.Region = s3a.region
	}
	writeDocument(w, http.StatusOK, result)
	return nil
}

// checkBucket returns an error if the bucket of a read does not exist.
func (s3a *S3ApiServer) checkBucket(r *s3Request) error {
	if err := checkReadHeaders(r.Header); err != nil {
		return err
	}
	_, err := s3a.metadata.GetBucket(r.Context(), r.Bucket)
	return err
}

const maxListedBuckets = 10000

type listBucketsResult struct {
	XMLName           xml.Name                        `xml:"ListAllMyBucketsResult"`
	XMLNS             string                          `xml:"xmlns,attr"`
	Buckets           struct{ Bucket []listedBucket } // clients expect it even if there are none
	Prefix            string                          `xml:",omitempty"`
	ContinuationToken string                          `xml:",omitempty"`
}

type listedBucket struct {
	Name         string
	CreationDate string
	BucketRegion string `xml:",omitempty"`
}

// ListBucketsHandler serves ListBuckets. There are no accounts yet, so it lists
// all buckets, and leaves out who owns them.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html
func (s3a *S3ApiServer) ListBucketsHandler(w http.ResponseWriter, r *s3Request) error {
	query := r.URL.Query()
	prefix := query.Get("prefix")
	if !utf8.ValidString(prefix) {
		return errInvalidURI
	}
	// The API reference calls it not supported to ask one region for the buckets
	// in another.
	region := query.Get("bucket-region")
	if region != "" && region != s3a.region {
		return invalidArgument("Argument bucket-region must be the region of this endpoint")
	}
	limit, err := r.queryNumber("max-buckets", maxListedBuckets)
	if err != nil || limit < 1 || limit > maxListedBuckets {
		return invalidArgument("Argument max-buckets must be an integer between 1 and 10000")
	}
	after := ""
	if token := query.Get("continuation-token"); token != "" {
		if after, err = parseContinuationToken(token); err != nil {
			return err
		}
	}
	// Clients that use none of these parameters do not know that there can be
	// more pages.
	paginated := prefix != "" || region != "" || query.Get("max-buckets") != "" || after != ""
	if !paginated {
		limit = math.MaxInt - 1
	}

	// One more tells whether there are more.
	buckets, err := s3a.metadata.ListBuckets(r.Context(), prefix, after, limit+1)
	if err != nil {
		return err
	}
	result := listBucketsResult{XMLNS: xmlNamespace, Prefix: prefix}
	if len(buckets) > limit {
		buckets = buckets[:limit]
		result.ContinuationToken = continuationToken(buckets[limit-1].Name)
	}
	for _, bucket := range buckets {
		listed := listedBucket{Name: bucket.Name, CreationDate: formatTime(bucket.Created)}
		if paginated {
			listed.BucketRegion = s3a.region
		}
		result.Buckets.Bucket = append(result.Buckets.Bucket, listed)
	}
	writeDocument(w, http.StatusOK, result)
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
	for _, suffix := range []string{"-s3alias", "--ol-s3", ".mrap", "--x-s3", tableStorageSuffix, "-an"} {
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

// readDocument reads the XML document in the request body.
func (r *s3Request) readDocument(w http.ResponseWriter, maxSize int64) ([]byte, error) {
	body, err := r.verifiedBody(w)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(body, maxSize+1))
	if err == nil && int64(len(data)) > maxSize {
		return nil, errMalformedXML
	}
	return data, err
}
