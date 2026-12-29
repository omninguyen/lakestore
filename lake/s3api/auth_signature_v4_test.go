package s3api

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// The access key of the examples in the AWS documentation.
const (
	testAccessKey = "AKIAIOSFODNN7EXAMPLE"
	testSecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
)

func testIAM(t *testing.T) *IdentityAccessManagement {
	t.Helper()
	iam, err := parseIdentities(strings.NewReader(`{"identities": [{"name": "alice", "credentials": [{"accessKey": "`+testAccessKey+`", "secretKey": "`+testSecretKey+`"}]}]}`), "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	return iam
}

// Examples that AWS published for S3.
func TestAuthenticateAWSExamples(t *testing.T) {
	now := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	const scope = "AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request"

	header := httptest.NewRequest("GET", "/test.txt", nil)
	header.Host = "examplebucket.s3.amazonaws.com"
	header.Header.Set("Range", "bytes=0-9")
	header.Header.Set("x-amz-content-sha256", emptySHA256)
	header.Header.Set("x-amz-date", "20130524T000000Z")
	header.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+scope+",SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")

	presigned := httptest.NewRequest("GET", "/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential="+url.QueryEscape(scope)+"&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404", nil)
	presigned.Host = "examplebucket.s3.amazonaws.com"

	for name, r := range map[string]*http.Request{"header": header, "presigned": presigned} {
		if id, _, err := testIAM(t).authenticate(r, s3Service, r.Header.Get("X-Amz-Content-Sha256"), now); err != nil || id.Name != "alice" {
			t.Errorf("%s: identity %v, error %v", name, id, err)
		}
	}
}

// The AWS SDK signs requests for keys that are easy to encode differently.
func TestAuthenticateSDK(t *testing.T) {
	s3a := &S3ApiServer{log: slog.New(slog.DiscardHandler), iam: testIAM(t)}
	router := s3a.newRouter()
	router.Get(string(opGetObject)).Handler(s3a.handle(opGetObject, func(w http.ResponseWriter, r *s3Request) error {
		_, err := io.WriteString(w, r.Identity.Name+"|"+r.Key)
		return err
	}))
	srv := httptest.NewServer(router)
	defer srv.Close()

	client := func(accessKey, secretKey, region string) *s3.Client {
		return s3.New(s3.Options{
			Region:       region,
			BaseEndpoint: aws.String(srv.URL),
			UsePathStyle: true,
			Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		})
	}
	c := client(testAccessKey, testSecretKey, "us-east-1")
	for _, key := range []string{"a/b.txt", "a//b", "a/../b", "/lead", "dir/", "a b+c", "ảnh.png", "a%20b", "a%2Fb", "x!*'()&=?#;,:@$~", "a\nb"} {
		in := &s3.GetObjectInput{
			Bucket:              aws.String("bkt"),
			Key:                 aws.String(key),
			Range:               aws.String("bytes=0-9"),
			ResponseContentType: aws.String("text/plain; a=b+c  d"),
		}
		out, err := c.GetObject(t.Context(), in)
		if err != nil {
			t.Errorf("%q: %v", key, err)
			continue
		}
		body, _ := io.ReadAll(out.Body)
		out.Body.Close()
		if string(body) != "alice|"+key {
			t.Errorf("%q: body %q", key, body)
		}

		p, err := s3.NewPresignClient(c).PresignGetObject(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest("GET", p.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header = p.SignedHeader.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(body) != "alice|"+key {
			t.Errorf("%q presigned: status %d, body %q", key, resp.StatusCode, body)
		}
	}

	wantCode := func(what string, err error, want string) {
		t.Helper()
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != want {
			t.Errorf("%s: %v, want %s", what, err, want)
		}
	}
	in := &s3.GetObjectInput{Bucket: aws.String("bkt"), Key: aws.String("k")}
	_, err := client("UNKNOWN", testSecretKey, "us-east-1").GetObject(t.Context(), in)
	wantCode("unknown access key", err, "InvalidAccessKeyId")
	_, err = client(testAccessKey, "wrong", "us-east-1").GetObject(t.Context(), in)
	wantCode("wrong secret key", err, "SignatureDoesNotMatch")
	_, err = client(testAccessKey, testSecretKey, "eu-west-1").GetObject(t.Context(), in)
	wantCode("wrong region", err, "AuthorizationHeaderMalformed")

	// Signed requests with a body, or to other routes, authenticate as well.
	_, err = c.PutObjectAcl(t.Context(), &s3.PutObjectAclInput{Bucket: aws.String("bkt"), Key: aws.String("k"), AccessControlPolicy: &types.AccessControlPolicy{}})
	wantCode("PutObjectAcl", err, "NotImplemented")
	_, err = c.GetObjectAcl(t.Context(), &s3.GetObjectAclInput{Bucket: aws.String("bkt"), Key: aws.String("k")})
	wantCode("GetObjectAcl", err, "NotImplemented")
	_, err = c.GetBucketPolicy(t.Context(), &s3.GetBucketPolicyInput{Bucket: aws.String("bkt")})
	wantCode("GetBucketPolicy", err, "NotImplemented")
}

func TestAuthenticateRejects(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	creds := aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey}
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })

	// Both return a request that is valid at now, signed at the given time.
	signHeader := func(at time.Time) *http.Request {
		r := httptest.NewRequest("GET", "/bkt/k?response-content-type=a", nil)
		r.Header.Set("X-Amz-Content-Sha256", emptySHA256)
		r.Header.Set("X-Amz-Rdma-Token", "good")
		r.Header["X-Amz-Meta-Note"] = []string{"  a   b ", "c"} // signed as "a b,c"
		if err := signer.SignHTTP(t.Context(), creds, r, emptySHA256, "s3", "us-east-1", at); err != nil {
			t.Fatal(err)
		}
		return r
	}
	presign := func(at time.Time, expires string) *http.Request {
		r := httptest.NewRequest("GET", "/bkt/k?X-Amz-Expires="+expires, nil)
		uri, _, err := signer.PresignHTTP(t.Context(), creds, r, unsignedPayload, "s3", "us-east-1", at)
		if err != nil {
			t.Fatal(err)
		}
		u, err := url.Parse(uri)
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewRequest("GET", u.RequestURI(), nil)
	}
	setQuery := func(r *http.Request, name, value string) {
		q := r.URL.Query()
		if q.Del(name); value != "" {
			q.Set(name, value)
		}
		r.URL.RawQuery = q.Encode()
	}
	replaceAuth := func(r *http.Request, old, new string) {
		auth := r.Header.Get("Authorization")
		if !strings.Contains(auth, old) {
			t.Fatalf("%q not in %q", old, auth)
		}
		r.Header.Set("Authorization", strings.Replace(auth, old, new, 1))
	}

	header := func(edit func(r *http.Request)) *http.Request { r := signHeader(now); edit(r); return r }
	query := func(edit func(r *http.Request)) *http.Request { r := presign(now, "900"); edit(r); return r }
	tests := []struct {
		name string
		r    *http.Request
		want string // error code; empty if the request is valid
	}{
		{"header", signHeader(now), ""},
		{"header, 15 minutes old", signHeader(now.Add(-15 * time.Minute)), ""},
		{"header, 15 minutes ahead", signHeader(now.Add(15 * time.Minute)), ""},
		{"header, too old", signHeader(now.Add(-15*time.Minute - time.Second)), "RequestTimeTooSkewed"},
		{"header, too far ahead", signHeader(now.Add(15*time.Minute + time.Second)), "RequestTimeTooSkewed"},
		{"presigned", presign(now, "900"), ""},
		{"presigned, last second", presign(now.Add(-900*time.Second), "900"), ""},
		{"presigned, expired", presign(now.Add(-901*time.Second), "900"), "AccessDenied"},
		{"presigned, 7 days", presign(now.Add(-6*24*time.Hour), "604800"), ""},
		{"presigned, over 7 days", presign(now, "604801"), "AuthorizationQueryParametersError"},
		{"presigned, 0 seconds", presign(now, "0"), "AuthorizationQueryParametersError"},
		{"presigned, negative expiry", presign(now, "-1"), "AuthorizationQueryParametersError"},
		{"presigned, bad expiry", presign(now, "x"), "AuthorizationQueryParametersError"},
		{"presigned, future", presign(now.Add(time.Hour), "900"), "RequestTimeTooSkewed"},

		{"nothing", httptest.NewRequest("GET", "/bkt/k", nil), "AccessDenied"},
		{"both", header(func(r *http.Request) { r.URL.RawQuery = presign(now, "900").URL.RawQuery }), "InvalidArgument"},
		{"signature version 2", header(func(r *http.Request) { r.Header.Set("Authorization", "AWS AKIAIOSFODNN7EXAMPLE:c2ln") }), "InvalidRequest"},
		{"presigned, signature version 2", httptest.NewRequest("GET", "/bkt/k?AWSAccessKeyId=AKIAIOSFODNN7EXAMPLE&Signature=c2ln&Expires=1767323045", nil), "InvalidRequest"},
		{"presigned, other algorithm", query(func(r *http.Request) { setQuery(r, "X-Amz-Algorithm", "AWS4-ECDSA-P256-SHA256") }), "InvalidRequest"},

		// Changes to what was signed.
		{"method", header(func(r *http.Request) { r.Method = "DELETE" }), "SignatureDoesNotMatch"},
		{"path", header(func(r *http.Request) { r.URL.Path = "/bkt/other" }), "SignatureDoesNotMatch"},
		{"host", header(func(r *http.Request) { r.Host = "other" }), "SignatureDoesNotMatch"},
		{"query changed", header(func(r *http.Request) { setQuery(r, "response-content-type", "b") }), "SignatureDoesNotMatch"},
		{"query added", header(func(r *http.Request) { setQuery(r, "acl", "1") }), "SignatureDoesNotMatch"},
		{"payload hash", header(func(r *http.Request) { r.Header.Set("X-Amz-Content-Sha256", unsignedPayload) }), "SignatureDoesNotMatch"},
		{"time", header(func(r *http.Request) { r.Header.Set("X-Amz-Date", "20260102T030406Z") }), "SignatureDoesNotMatch"},
		{"RDMA token changed", header(func(r *http.Request) { r.Header.Set("X-Amz-Rdma-Token", "evil") }), "SignatureDoesNotMatch"},
		{"RDMA token second value", header(func(r *http.Request) { r.Header.Add("X-Amz-Rdma-Token", "evil") }), "SignatureDoesNotMatch"},
		{"RDMA token removed", header(func(r *http.Request) { r.Header.Del("X-Amz-Rdma-Token") }), "SignatureDoesNotMatch"},
		{"RDMA token no longer signed", header(func(r *http.Request) { replaceAuth(r, ";x-amz-rdma-token", "") }), "AccessDenied"},
		{"unsigned x-amz header", header(func(r *http.Request) { r.Header.Set("X-Amz-Request-Payer", "requester") }), "AccessDenied"},
		{"unsigned other header", header(func(r *http.Request) { r.Header.Set("Range", "bytes=0-9") }), ""},
		{"presigned, path", query(func(r *http.Request) { r.URL.Path = "/bkt/other" }), "SignatureDoesNotMatch"},
		{"presigned, longer expiry", query(func(r *http.Request) { setQuery(r, "X-Amz-Expires", "9000") }), "SignatureDoesNotMatch"},
		{"presigned, RDMA token added", query(func(r *http.Request) { r.Header.Set("X-Amz-Rdma-Token", "evil") }), "AccessDenied"},

		// Malformed or incomplete signatures.
		{"no payload hash", header(func(r *http.Request) { r.Header.Del("X-Amz-Content-Sha256") }), "MissingSecurityHeader"},
		{"no date", header(func(r *http.Request) { r.Header.Del("X-Amz-Date") }), "MissingSecurityHeader"},
		{"bad date", header(func(r *http.Request) { r.Header.Set("X-Amz-Date", "today") }), "MissingSecurityHeader"},
		{"other day in the scope", header(func(r *http.Request) { replaceAuth(r, "/20260102/", "/20260101/") }), "AuthorizationHeaderMalformed"},
		{"other service", header(func(r *http.Request) { replaceAuth(r, "/s3/", "/iam/") }), "AuthorizationHeaderMalformed"},
		{"other region", header(func(r *http.Request) { replaceAuth(r, "/us-east-1/", "/eu-west-1/") }), "AuthorizationHeaderMalformed"},
		{"other terminator", header(func(r *http.Request) { replaceAuth(r, "/aws4_request", "/aws5_request") }), "AuthorizationHeaderMalformed"},
		{"no signature", header(func(r *http.Request) { replaceAuth(r, ", Signature=", ", Sig=") }), "AuthorizationHeaderMalformed"},
		{"empty signature", header(func(r *http.Request) {
			a, _, _ := strings.Cut(r.Header.Get("Authorization"), "Signature=")
			r.Header.Set("Authorization", a+"Signature=")
		}), "AuthorizationHeaderMalformed"},
		{"credential twice", header(func(r *http.Request) { replaceAuth(r, "Credential=", "Credential=x, Credential=") }), "AuthorizationHeaderMalformed"},
		{"host not signed", header(func(r *http.Request) { replaceAuth(r, "=host;", "=") }), "AuthorizationHeaderMalformed"},
		{"algorithm only", header(func(r *http.Request) { r.Header.Set("Authorization", "AWS4-HMAC-SHA256") }), "AuthorizationHeaderMalformed"},
		{"unknown access key", header(func(r *http.Request) { replaceAuth(r, testAccessKey, "UNKNOWN") }), "InvalidAccessKeyId"},
		{"session token", header(func(r *http.Request) { r.Header.Set("X-Amz-Security-Token", "t") }), "InvalidToken"},
		{"presigned, session token", query(func(r *http.Request) { setQuery(r, "X-Amz-Security-Token", "t") }), "InvalidToken"},
		{"presigned, no algorithm", query(func(r *http.Request) { setQuery(r, "X-Amz-Algorithm", "") }), "InvalidRequest"},
		{"presigned, no credential", query(func(r *http.Request) { setQuery(r, "X-Amz-Credential", "") }), "AuthorizationQueryParametersError"},
		{"presigned, no date", query(func(r *http.Request) { setQuery(r, "X-Amz-Date", "") }), "AuthorizationQueryParametersError"},
		{"presigned, no expiry", query(func(r *http.Request) { setQuery(r, "X-Amz-Expires", "") }), "AuthorizationQueryParametersError"},
		{"presigned, no signed headers", query(func(r *http.Request) { setQuery(r, "X-Amz-SignedHeaders", "") }), "AuthorizationQueryParametersError"},
		{"presigned, no signature", query(func(r *http.Request) { setQuery(r, "X-Amz-Signature", "") }), "AuthorizationQueryParametersError"},
	}
	iam := testIAM(t)
	for _, tt := range tests {
		id, _, err := iam.authenticate(tt.r, s3Service, tt.r.Header.Get("X-Amz-Content-Sha256"), now)
		if tt.want == "" {
			if err != nil || id == nil || id.Name != "alice" {
				t.Errorf("%s: identity %v, error %v", tt.name, id, err)
			}
			continue
		}
		var got *s3Error
		if !errors.As(err, &got) || got.Code != tt.want || id != nil {
			t.Errorf("%s: identity %v, error %v; want %s", tt.name, id, err, tt.want)
		}
	}
}

// The Date header may take the place of X-Amz-Date.
func TestAuthenticateDateHeader(t *testing.T) {
	iam := testIAM(t)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	r := httptest.NewRequest("GET", "/bkt/k", nil)
	r.Header.Set("Date", now.Format(http.TimeFormat))
	r.Header.Set("X-Amz-Content-Sha256", emptySHA256)
	sig := &signatureV4{
		scope:         credentialScope{"20260102", "us-east-1", "s3", "aws4_request"},
		time:          now,
		signedHeaders: []string{"date", "host", "x-amz-content-sha256"},
		payloadHash:   emptySHA256,
	}
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testAccessKey+"/"+sig.scope.String()+", SignedHeaders=date;host;x-amz-content-sha256, Signature="+sig.compute(r, testSecretKey))
	if id, _, err := iam.authenticate(r, s3Service, r.Header.Get("X-Amz-Content-Sha256"), now); err != nil || id.Name != "alice" {
		t.Errorf("identity %v, error %v", id, err)
	}
}
