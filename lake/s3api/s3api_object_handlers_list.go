package s3api

import (
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"
)

const maxListedKeys = 1000

// listObjectsResult is what the results of ListObjectsV2 and ListObjects have in
// common.
type listObjectsResult struct {
	XMLNS          string `xml:"xmlns,attr"`
	Name           string
	Prefix         string
	Delimiter      string `xml:",omitempty"`
	MaxKeys        int
	EncodingType   string `xml:",omitempty"`
	IsTruncated    bool
	Contents       []listedObject
	CommonPrefixes []commonPrefix
}

type listedObject struct {
	Key               string
	LastModified      string
	ETag              string
	ChecksumAlgorithm string `xml:",omitempty"`
	ChecksumType      string `xml:",omitempty"`
	Size              int64
	StorageClass      string
}

type commonPrefix struct {
	Prefix string
}

type listObjectsV2Result struct {
	XMLName xml.Name `xml:"ListBucketResult"`
	listObjectsResult
	KeyCount              int
	StartAfter            *string
	ContinuationToken     *string
	NextContinuationToken string `xml:",omitempty"`
}

type listObjectsV1Result struct {
	XMLName xml.Name `xml:"ListBucketResult"`
	listObjectsResult
	Marker     string
	NextMarker string `xml:",omitempty"`
}

// ListObjectsV2Handler serves ListObjectsV2. There are no accounts yet, so it
// leaves out who owns the objects, even with fetch-owner.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
func (s3a *S3ApiServer) ListObjectsV2Handler(w http.ResponseWriter, r *s3Request) error {
	args, err := r.listArguments("start-after", "max-keys")
	if err != nil {
		return err
	}
	var result listObjectsV2Result
	query := r.URL.Query()
	if query.Has("start-after") {
		startAfter := args.encode(args.After)
		result.StartAfter = &startAfter
	}
	if query.Has("continuation-token") {
		token := query.Get("continuation-token")
		result.ContinuationToken = &token
		if token != "" {
			if args.After, err = parseContinuationToken(token); err != nil {
				return err
			}
		}
	}
	last, err := s3a.listObjects(r, args, &result.listObjectsResult)
	if err != nil {
		return err
	}
	result.KeyCount = len(result.Contents) + len(result.CommonPrefixes)
	if result.IsTruncated {
		result.NextContinuationToken = continuationToken(last)
	}
	writeDocument(w, http.StatusOK, result)
	return nil
}

// ListObjectsHandler serves the older ListObjects. Like ListObjectsV2Handler, it
// leaves out who owns the objects.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjects.html
func (s3a *S3ApiServer) ListObjectsHandler(w http.ResponseWriter, r *s3Request) error {
	args, err := r.listArguments("marker", "max-keys")
	if err != nil {
		return err
	}
	result := listObjectsV1Result{Marker: args.encode(args.After)}
	last, err := s3a.listObjects(r, args, &result.listObjectsResult)
	if err != nil {
		return err
	}
	// Without a delimiter, clients go on after the last key.
	if result.IsTruncated && args.Delimiter != "" {
		result.NextMarker = args.encode(last)
	}
	writeDocument(w, http.StatusOK, result)
	return nil
}

// listObjects fills in the result. If that is truncated, the rest of the list
// is what comes after last.
func (s3a *S3ApiServer) listObjects(r *s3Request, args *listArguments, result *listObjectsResult) (last string, err error) {
	if err := checkReadHeaders(r.Header); err != nil {
		return "", err
	}
	query := args.ListQuery
	query.Limit++ // to see whether there are more
	objects, err := s3a.metadata.ListObjects(r.Context(), r.Bucket, query)
	if err != nil {
		return "", err
	}
	*result = listObjectsResult{
		XMLNS:        xmlNamespace,
		Name:         r.Bucket,
		Prefix:       args.encode(args.Prefix),
		Delimiter:    args.encode(args.Delimiter),
		MaxKeys:      args.Limit,
		EncodingType: args.encodingType,
		IsTruncated:  len(objects) > args.Limit && args.Limit > 0,
	}
	for _, object := range objects[:min(args.Limit, len(objects))] {
		last = object.Key
		if object.CommonPrefix {
			result.CommonPrefixes = append(result.CommonPrefixes, commonPrefix{args.encode(object.Key)})
			continue
		}
		listed := listedObject{
			Key:          args.encode(object.Key),
			LastModified: formatTime(object.LastModified),
			ETag:         `"` + object.ETag + `"`,
			Size:         object.Size,
			StorageClass: "STANDARD",
		}
		if object.Checksum != nil {
			listed.ChecksumAlgorithm = object.Checksum.Algorithm
			listed.ChecksumType = object.Checksum.kind()
		}
		result.Contents = append(result.Contents, listed)
	}
	return last, nil
}

// listArguments are the query parameters of a request for a list of keys.
type listArguments struct {
	ListQuery           // its limit can be 0
	encodingType string // "url", or empty for none
}

// listArguments reads the query parameters. The arguments are the names of those
// that differ between the operations: after is where the list starts, and limit
// how long it can be.
func (r *s3Request) listArguments(after, limit string) (*listArguments, error) {
	query := r.URL.Query()
	args := &listArguments{
		ListQuery: ListQuery{
			Prefix:    query.Get("prefix"),
			Delimiter: query.Get("delimiter"),
			After:     query.Get(after),
		},
		encodingType: query.Get("encoding-type"),
	}
	for _, text := range []string{args.Prefix, args.Delimiter, args.After} {
		if !utf8.ValidString(text) {
			return nil, errInvalidURI // as in keys
		}
	}
	if args.encodingType != "" && args.encodingType != "url" {
		return nil, invalidArgument("Invalid Encoding Method specified in Request")
	}
	n, err := r.queryNumber(limit, maxListedKeys)
	args.Limit = min(n, maxListedKeys)
	return args, err
}

// encode returns a key, or a part of one, as the client wants it. XML cannot
// contain every character that keys can.
func (a *listArguments) encode(key string) string {
	if a.encodingType == "" {
		return key
	}
	// Clients differ in whether they decode "+" as a space.
	return strings.NewReplacer("+", "%20", "%2F", "/").Replace(url.QueryEscape(key))
}

// continuationToken returns a token for the rest of a list. Clients must not
// take it for a key, and it has only characters that are safe everywhere.
func continuationToken(last string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(last))
}

func parseContinuationToken(token string) (last string, err error) {
	data, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || !utf8.Valid(data) {
		return "", invalidArgument("The continuation token provided is incorrect")
	}
	return string(data), nil
}
