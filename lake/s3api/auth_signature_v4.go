package s3api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// AWS Signature Version 4, in the Authorization header or in the query string
// of a presigned URL:
// https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html
// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html

const (
	signV4Algorithm = "AWS4-HMAC-SHA256"
	unsignedPayload = "UNSIGNED-PAYLOAD"
	emptySHA256     = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	iso8601Format   = "20060102T150405Z"
	maxClockSkew    = 15 * time.Minute
	maxExpires      = 604800 // seconds: 7 days
)

// signatureV4 is a signature with what is needed to verify it.
type signatureV4 struct {
	accessKey     string
	scope         credentialScope
	time          time.Time
	signedHeaders []string
	payloadHash   string
	signature     string
	key           []byte // set by compute
}

type credentialScope struct {
	date, region, service, terminator string
}

func (s credentialScope) String() string {
	return s.date + "/" + s.region + "/" + s.service + "/" + s.terminator
}

// authenticate returns the identity that signed the request for a service, and
// the signature. The payload hash is that of a request without a presigned URL.
//
// It does not compare the body with the payload hash in the signature: a
// handler that reads the body has to do that.
func (iam *IdentityAccessManagement) authenticate(r *http.Request, service, payloadHash string, now time.Time) (*Identity, *signatureV4, error) {
	query := r.URL.Query()
	presigned := query.Has("X-Amz-Algorithm") || query.Has("X-Amz-Signature")
	header := r.Header.Get("Authorization")

	var sig *signatureV4
	var err error
	switch {
	case presigned && header != "":
		return nil, nil, errMultipleAuth
	case presigned:
		sig, err = parsePresigned(query, service, now)
	case header != "":
		sig, err = parseAuthorization(r.Header, service, payloadHash, now)
	case query.Has("AWSAccessKeyId"): // Signature Version 2, the default of boto3
		return nil, nil, errUnsupportedAuth
	default:
		return nil, nil, errAccessDenied
	}
	if err != nil {
		return nil, nil, err
	}

	if sig.scope.region != iam.region {
		return nil, nil, wrongRegion(presigned, sig.scope.region, iam.region)
	}
	// Session tokens belong to temporary credentials, which are not supported.
	if r.Header.Get("X-Amz-Security-Token") != "" || query.Has("X-Amz-Security-Token") {
		return nil, nil, errInvalidToken
	}
	cred, ok := iam.credentials[sig.accessKey]
	if !ok {
		return nil, nil, errInvalidAccessKeyID
	}
	// Whoever passes on a signed request must not be able to add to it. For
	// one, X-Amz-Rdma-Token says which memory the object is written to.
	for name := range r.Header {
		name = strings.ToLower(name)
		if strings.HasPrefix(name, "x-amz-") && !slices.Contains(sig.signedHeaders, name) {
			return nil, nil, errHeadersNotSigned
		}
	}
	if !hmac.Equal([]byte(sig.signature), []byte(sig.compute(r, cred.secretKey))) {
		return nil, nil, errSignatureDoesNotMatch
	}
	return cred.identity, sig, nil
}

// parseAuthorization reads a signature from the request headers:
//
//	Authorization: AWS4-HMAC-SHA256 Credential=<access key>/<scope>, SignedHeaders=<names>, Signature=<hex>
func parseAuthorization(h http.Header, service, payloadHash string, now time.Time) (*signatureV4, error) {
	algorithm, rest, _ := strings.Cut(h.Get("Authorization"), " ")
	if algorithm != signV4Algorithm {
		return nil, errUnsupportedAuth
	}
	fields := make(map[string]string)
	for field := range strings.SplitSeq(rest, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(field), "=")
		if _, ok := fields[name]; ok {
			return nil, errAuthorizationHeaderMalformed
		}
		fields[name] = value
	}
	sig := &signatureV4{
		signedHeaders: strings.Split(fields["SignedHeaders"], ";"),
		signature:     fields["Signature"],
		payloadHash:   payloadHash,
	}
	if !sig.parseCredential(fields["Credential"], service) || len(fields) != 3 || sig.signature == "" || !slices.Contains(sig.signedHeaders, "host") {
		return nil, errAuthorizationHeaderMalformed
	}
	if sig.payloadHash == "" {
		return nil, errMissingSecurityHeader
	}

	var err error
	if date := h.Get("X-Amz-Date"); date != "" {
		sig.time, err = time.Parse(iso8601Format, date)
	} else {
		sig.time, err = http.ParseTime(h.Get("Date"))
	}
	if err != nil {
		return nil, errMissingDate
	}
	if sig.time.UTC().Format("20060102") != sig.scope.date {
		return nil, errAuthorizationHeaderMalformed
	}
	if now.Sub(sig.time).Abs() > maxClockSkew {
		return nil, errRequestTimeTooSkewed
	}
	return sig, nil
}

// parsePresigned reads a signature from the query string of a presigned URL.
func parsePresigned(query url.Values, service string, now time.Time) (*signatureV4, error) {
	if query.Get("X-Amz-Algorithm") != signV4Algorithm {
		return nil, errUnsupportedAuth
	}
	sig := &signatureV4{
		signedHeaders: strings.Split(query.Get("X-Amz-SignedHeaders"), ";"),
		signature:     query.Get("X-Amz-Signature"),
		// The payload is not known when the URL is signed.
		payloadHash: unsignedPayload,
	}
	if !sig.parseCredential(query.Get("X-Amz-Credential"), service) || sig.signature == "" || !slices.Contains(sig.signedHeaders, "host") {
		return nil, errAuthorizationQueryParameters
	}
	var err error
	if sig.time, err = time.Parse(iso8601Format, query.Get("X-Amz-Date")); err != nil || sig.time.Format("20060102") != sig.scope.date {
		return nil, errAuthorizationQueryParameters
	}
	expires, err := strconv.Atoi(query.Get("X-Amz-Expires"))
	if err != nil || expires < 1 || expires > maxExpires {
		return nil, errAuthorizationQueryParameters
	}
	if sig.time.Sub(now) > maxClockSkew {
		return nil, errRequestTimeTooSkewed
	}
	if now.After(sig.time.Add(time.Duration(expires) * time.Second)) {
		return nil, errRequestExpired
	}
	return sig, nil
}

// parseCredential reads "<access key>/<date>/<region>/<service>/aws4_request".
func (sig *signatureV4) parseCredential(s, service string) bool {
	parts := strings.Split(s, "/")
	if len(parts) != 5 {
		return false
	}
	sig.accessKey = parts[0]
	sig.scope = credentialScope{date: parts[1], region: parts[2], service: parts[3], terminator: parts[4]}
	return sig.scope.service == service && sig.scope.terminator == "aws4_request"
}

// compute returns the signature that the request should have.
func (sig *signatureV4) compute(r *http.Request, secretKey string) string {
	key := hmacSHA256([]byte("AWS4"+secretKey), sig.scope.date)
	key = hmacSHA256(key, sig.scope.region)
	key = hmacSHA256(key, sig.scope.service)
	sig.key = hmacSHA256(key, sig.scope.terminator)

	requestHash := sha256.Sum256([]byte(sig.canonicalRequest(r)))
	return sig.sign(signV4Algorithm, hex.EncodeToString(requestHash[:]))
}

// sign signs the lines in the scope of sig, whose key must be set.
func (sig *signatureV4) sign(algorithm string, lines ...string) string {
	stringToSign := strings.Join(append([]string{
		algorithm,
		sig.time.UTC().Format(iso8601Format),
		sig.scope.String(),
	}, lines...), "\n")
	return hex.EncodeToString(hmacSHA256(sig.key, stringToSign))
}

func (sig *signatureV4) canonicalRequest(r *http.Request) string {
	var query []string
	for name, values := range r.URL.Query() {
		if name == "X-Amz-Signature" {
			continue
		}
		for _, value := range values {
			query = append(query, uriEncode(name, false)+"="+uriEncode(value, false))
		}
	}
	slices.Sort(query)

	var headers strings.Builder
	for _, name := range sig.signedHeaders {
		values := slices.Clone(r.Header.Values(name))
		if name == "host" { // net/http moves it out of the headers
			values = []string{r.Host}
		}
		for i, value := range values {
			values[i] = strings.Join(strings.FieldsFunc(value, func(c rune) bool { return c == ' ' }), " ")
		}
		headers.WriteString(name + ":" + strings.Join(values, ",") + "\n")
	}

	path := r.URL.Path
	if sig.scope.service != s3Service {
		path = r.URL.EscapedPath() // all services but S3 encode it twice
	}
	return strings.Join([]string{
		r.Method,
		uriEncode(path, true),
		strings.Join(query, "&"),
		headers.String(),
		strings.Join(sig.signedHeaders, ";"),
		sig.payloadHash,
	}, "\n")
}

// uriEncode encodes every byte except the unreserved characters of RFC 3986
// and, if keepSlash is set, "/".
func uriEncode(s string, keepSlash bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		switch c := s[i]; {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9',
			c == '-', c == '.', c == '_', c == '~', c == '/' && keepSlash:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}
