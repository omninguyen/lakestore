package s3api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// awsChunkedRequest returns the example that AWS published for an upload in
// chunks, with or without a trailer, but with another body.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html
// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming-trailers.html
func awsChunkedRequest(t *testing.T, trailer bool, body io.Reader) *s3Request {
	t.Helper()
	r := httptest.NewRequest("PUT", "/examplebucket/chunkObject.txt", body)
	r.Host = "s3.amazonaws.com"
	headers := "content-encoding;content-length;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-storage-class"
	signature := "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
	r.Header.Set("Content-Length", "66824")
	r.Header.Set("x-amz-content-sha256", streamingPayload)
	if trailer {
		headers = "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-storage-class;x-amz-trailer"
		signature = "106e2a8a18243abcf37539882f36619c00e2dfc72633413f02d3b74544bfeb8e"
		r.Header.Set("Content-Length", "66946")
		r.Header.Set("x-amz-content-sha256", streamingPayloadTrailer)
		r.Header.Set("x-amz-trailer", "x-amz-checksum-crc32c")
	}
	r.Header.Set("Content-Encoding", "aws-chunked")
	r.Header.Set("x-amz-date", "20130524T000000Z")
	r.Header.Set("x-amz-decoded-content-length", "66560")
	r.Header.Set("x-amz-storage-class", "REDUCED_REDUNDANCY")
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders="+headers+",Signature="+signature)
	_, sig, err := testIAM(t).authenticate(r, s3Service, r.Header.Get("X-Amz-Content-Sha256"), time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return &s3Request{Request: r, signature: sig}
}

func awsChunkedBody(trailer bool) string {
	a := strings.Repeat("a", 65536)
	if trailer {
		return "10000;chunk-signature=b474d8862b1487a5145d686f57f013e54db672cee1c953b3010fb58501ef5aa2\r\n" + a + "\r\n" +
			"400;chunk-signature=1c1344b170168f8e65b41376b44b20fe354e373826ccbbe2c1d40a8cae51e5c7\r\n" + a[:1024] + "\r\n" +
			"0;chunk-signature=2ca2aba2005185cf7159c6277faf83795951dd77a3a99e6e65d5c9f85863f992\r\n" +
			"x-amz-checksum-crc32c:sOO8/Q==\r\n" +
			"x-amz-trailer-signature:d81f82fc3505edab99d459891051a732e8730629a2e4a59689829ca17fe2e435\r\n\r\n"
	}
	return "10000;chunk-signature=ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648\r\n" + a + "\r\n" +
		"400;chunk-signature=0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497\r\n" + a[:1024] + "\r\n" +
		"0;chunk-signature=b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\r\n\r\n"
}

func TestChunkedReaderAWSExamples(t *testing.T) {
	want := strings.Repeat("a", 66560)
	for _, trailer := range []bool{false, true} {
		for name, wrap := range map[string]func(io.Reader) io.Reader{
			"":                func(r io.Reader) io.Reader { return r },
			"byte by byte":    iotest.OneByteReader,
			"data with error": iotest.DataErrReader,
		} {
			r := awsChunkedRequest(t, trailer, wrap(strings.NewReader(awsChunkedBody(trailer))))
			body, size, err := r.objectBody(httptest.NewRecorder())
			if err != nil || size != 66560 {
				t.Fatalf("size %d, %v", size, err)
			}
			if got, err := io.ReadAll(body); err != nil || string(got) != want {
				t.Errorf("trailer %v %s: %d bytes, %v", trailer, name, len(got), err)
			}
			if got := r.Trailer.Get("x-amz-checksum-crc32c"); trailer && got != "sOO8/Q==" {
				t.Errorf("checksum %q", got)
			}
		}
	}
}

func TestChunkedReaderErrors(t *testing.T) {
	flip := func(old, new string) func(string) string {
		return func(body string) string {
			if strings.Count(body, old) != 1 {
				t.Fatalf("%q is %d times in the body", old, strings.Count(body, old))
			}
			return strings.Replace(body, old, new, 1)
		}
	}
	cut := func(sep string) func(string) string {
		return func(body string) string { return body[:strings.Index(body, sep)] }
	}
	for _, tt := range []struct {
		name    string
		trailer bool
		change  func(string) string
		want    error // nil if the body is as good as before
	}{
		{"data of the first chunk", false, flip("8648\r\na", "8648\r\nb"), errSignatureDoesNotMatch},
		{"data of the last chunk", false, flip("a\r\n0;", "b\r\n0;"), errSignatureDoesNotMatch},
		{"first signature", false, flip("=ad80", "=ad81"), errSignatureDoesNotMatch},
		{"last signature", false, flip("=b6c6", "=b6c7"), errSignatureDoesNotMatch},
		{"no signature", false, flip("0;chunk-signature=b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9", "0"), errSignatureDoesNotMatch},
		{"chunk left out", false, func(s string) string {
			return s[:strings.Index(s, "400;")] + s[strings.Index(s, "0;chunk-signature=b6"):]
		}, errSignatureDoesNotMatch},
		{"length", false, flip("400;", "3ff;"), errMalformedChunk},
		{"no length", false, flip("400;", ";"), errMalformedChunk},
		{"negative length", false, flip("400;", "-400;"), errMalformedChunk},
		{"huge length", false, flip("400;", "8000000000000000;"), errMalformedChunk},
		{"long line", false, flip("400;", strings.Repeat("0", 70000)+"400;"), errMalformedChunk},
		{"cut in the data", false, func(s string) string { return s[:1000] }, errIncompleteBody},
		{"cut after the data", false, cut("\r\n400;"), errIncompleteBody},
		{"cut after a chunk", false, cut("400;"), errIncompleteBody},
		{"cut in a line", false, cut("signature=0055"), errIncompleteBody},
		{"cut before the end", false, cut("0;chunk-signature=b6"), errIncompleteBody},
		{"empty", false, func(string) string { return "" }, errIncompleteBody},
		{"unexpected trailer", false, func(s string) string { return s + "x-amz-checksum-crc32c:sOO8/Q==\r\n" }, errMalformedTrailer},
		{"no empty line at the end", false, func(s string) string { return strings.TrimSuffix(s, "\r\n") }, nil},

		{"checksum", true, flip("sOO8", "sOO9"), errSignatureDoesNotMatch},
		{"trailer signature", true, flip(":d81f", ":d81e"), errSignatureDoesNotMatch},
		{"no trailer signature", true, cut("x-amz-trailer-signature"), errSignatureDoesNotMatch},
		{"no trailer", true, cut("x-amz-checksum-crc32c"), errMalformedTrailer},
		{"other trailer", true, flip("crc32c:", "crc32:"), errMalformedTrailer},
		{"checksum twice", true, flip("x-amz-trailer-signature", "x-amz-checksum-crc32c:sOO8/Q==\r\nx-amz-trailer-signature"), errMalformedTrailer},
		{"long trailer", true, func(s string) string { return s + strings.Repeat("\r\n", maxTrailerLength) }, errMalformedTrailer},
		// As in the user guide.
		{"other line ends", true, flip("sOO8/Q==\r\n", "sOO8/Q==\n\r\n"), nil},
		{"empty line before the trailer", true, flip("f992\r\n", "f992\r\n\r\n"), nil},
	} {
		r := awsChunkedRequest(t, tt.trailer, strings.NewReader(tt.change(awsChunkedBody(tt.trailer))))
		body, _, err := r.objectBody(httptest.NewRecorder())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(body); !errors.Is(err, tt.want) {
			t.Errorf("%s: %v, want %v", tt.name, err, tt.want)
		}
		if _, err := body.Read(make([]byte, 1)); tt.want != nil && !errors.Is(err, tt.want) {
			t.Errorf("%s: %v after the error", tt.name, err)
		}
	}
}

// encodeChunks encodes data without signatures.
func encodeChunks(data string, length int, trailer string) string {
	var b strings.Builder
	for len(data) > 0 {
		n := min(length, len(data))
		fmt.Fprintf(&b, "%x\r\n%s\r\n", n, data[:n])
		data = data[n:]
	}
	return b.String() + "0\r\n" + trailer + "\r\n"
}

func TestPutObjectUnsignedChunks(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	const crc32 = "x-amz-checksum-crc32"
	for _, tt := range []struct {
		name, data, body string
		size             int
		encoding         string
		code             string
	}{
		{name: "small", data: "123456789", body: encodeChunks("123456789", minChunkLength, crc32+":y/Q5Jg==\r\n")},
		{name: "empty", data: "", body: encodeChunks("", minChunkLength, crc32+":AAAAAA==\r\n")},
		{name: "upper case", data: "123456789", body: encodeChunks("123456789", minChunkLength, "X-Amz-Checksum-Crc32: y/Q5Jg==\r\n")},
		{name: "encoded", data: "123456789", encoding: "AWS-chunked, gzip", body: encodeChunks("123456789", minChunkLength, crc32+":y/Q5Jg==\r\n")},
		// Some SDKs send signatures without saying so.
		{name: "signatures", data: "123456789", body: "9;chunk-signature=0\r\n123456789\r\n0;chunk-signature=0\r\n" + crc32 + ":y/Q5Jg==\r\n\r\n"},

		{name: "other checksum", data: "123456789", body: encodeChunks("123456789", minChunkLength, crc32+":AAAAAA==\r\n"), code: "BadDigest"},
		{name: "invalid checksum", data: "123456789", body: encodeChunks("123456789", minChunkLength, crc32+":abc\r\n"), code: "InvalidRequest"},
		{name: "no checksum", data: "123456789", body: encodeChunks("123456789", minChunkLength, ""), code: "MalformedTrailerError"},
		{name: "small chunks", data: "123456789", body: encodeChunks("123456789", 5, crc32+":y/Q5Jg==\r\n"), code: "InvalidChunkSizeError"},
		{name: "less data", data: "12345678", body: encodeChunks("12345678", minChunkLength, crc32+":y/Q5Jg==\r\n"), size: 9, code: "IncompleteBody"},
		{name: "more data", data: "123456789", body: encodeChunks("123456789", minChunkLength, crc32+":y/Q5Jg==\r\n"), size: 8, code: "IncompleteBody"},
	} {
		if tt.size == 0 {
			tt.size = len(tt.data)
		}
		headers := []string{"x-amz-content-sha256", streamingUnsignedTrailer, "x-amz-trailer", crc32, "x-amz-sdk-checksum-algorithm", "CRC32", "x-amz-decoded-content-length", fmt.Sprint(tt.size)}
		if tt.encoding != "" {
			headers = append(headers, "Content-Encoding", tt.encoding)
		} else {
			headers = append(headers, "Content-Encoding", "aws-chunked")
		}
		resp, body := g.put(t, "/bkt/new", tt.body, headers...)
		checkPut(t, tt.name, resp, body, tt.code)
		if tt.code != "" {
			continue
		}
		if resp.Header.Get("ETag") != `"`+md5Hex(tt.data)+`"` || resp.Header.Get(crc32) == "" {
			t.Errorf("%s: response %v", tt.name, resp.Header)
		}
		encoding := ""
		if tt.encoding != "" {
			encoding = "gzip"
		}
		resp, got := g.do(t, "GET", "/bkt/new", "Accept-Encoding", "identity")
		if got != tt.data || resp.Header.Get("Content-Encoding") != encoding {
			t.Errorf("%s: got %q, %v", tt.name, got, resp.Header)
		}
	}
	if left := g.filesLeft(t, volume); left != 1 {
		t.Errorf("%d files are left, want that of the last object", left)
	}
}

// signChunks returns the headers and the body of an upload with signed chunks.
// The code that signs them is checked by TestChunkedReaderAWSExamples.
func signChunks(t *testing.T, r *http.Request, data string, length int, at time.Time) {
	t.Helper()
	const scope = "/us-east-1/s3/aws4_request"
	r.Header.Set("x-amz-content-sha256", streamingPayload)
	r.Header.Set("x-amz-date", at.Format(iso8601Format))
	r.Header.Set("x-amz-decoded-content-length", fmt.Sprint(len(data)))
	sig := &signatureV4{
		accessKey:     testAccessKey,
		scope:         credentialScope{at.Format("20060102"), "us-east-1", "s3", "aws4_request"},
		time:          at,
		signedHeaders: []string{"host", "x-amz-content-sha256", "x-amz-date", "x-amz-decoded-content-length"},
		payloadHash:   streamingPayload,
	}
	previous := sig.compute(r, testSecretKey)
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testAccessKey+"/"+at.Format("20060102")+scope+",SignedHeaders="+strings.Join(sig.signedHeaders, ";")+",Signature="+previous)
	var body bytes.Buffer
	for {
		n := min(length, len(data))
		sum := sha256.Sum256([]byte(data[:n]))
		previous = sig.sign("AWS4-HMAC-SHA256-PAYLOAD", previous, emptySHA256, hex.EncodeToString(sum[:]))
		fmt.Fprintf(&body, "%x;chunk-signature=%s\r\n%s\r\n", n, previous, data[:n])
		if n == 0 {
			break
		}
		data = data[n:]
	}
	r.Body, r.ContentLength = io.NopCloser(&body), int64(body.Len())
}

func TestPutObjectSignedChunks(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	s3a := &S3ApiServer{log: newTestLog(t), iam: testIAM(t), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	data := randomData(5*testChunkSize + 1)
	for _, length := range []int{minChunkLength, testChunkSize, testChunkSize + 1, 100_000, len(data), len(data) + 1} {
		for _, tampered := range []bool{false, true} {
			r, err := http.NewRequest("PUT", g.URL+"/bkt/signed", nil)
			if err != nil {
				t.Fatal(err)
			}
			signChunks(t, r, data, length, time.Now().UTC())
			code := ""
			if tampered {
				body, _ := io.ReadAll(r.Body)
				body[len(body)-200]++ // near the end of the data
				r.Body, code = io.NopCloser(bytes.NewReader(body)), "SignatureDoesNotMatch"
			}
			stored := g.filesLeft(t, volume)
			resp, err := http.DefaultClient.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			checkPut(t, fmt.Sprintf("chunks of %d, tampered: %v", length, tampered), resp, string(body), code)
			if left := g.filesLeft(t, volume); tampered && left != stored {
				t.Errorf("%d files are left", left-stored)
			}
			if object, err := g.store.GetObject(t.Context(), "bkt", "signed"); err != nil || object.ETag != md5Hex(data) {
				t.Errorf("chunks of %d: %+v, %v", length, object, err)
			}
		}
	}
}

// Over TLS, the SDK sends the checksum in a trailer.
func TestPutObjectStreamSDK(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	var kinds []string
	s3a := &S3ApiServer{log: newTestLog(t), iam: testIAM(t), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	router := s3a.newRouter()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" {
			kinds = append(kinds, r.Header.Get("x-amz-content-sha256"))
		}
		router.ServeHTTP(w, r)
	}))
	defer srv.Close()
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		UsePathStyle: true,
		HTTPClient:   srv.Client(),
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
	for _, size := range []int{0, 1, 3*testChunkSize + 1} {
		data := randomData(size)
		_, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("bkt"), Key: aws.String("stream"), Body: struct{ io.Reader }{strings.NewReader(data)}, ContentLength: aws.Int64(int64(size)), ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
		if err != nil {
			t.Fatal(err)
		}
		out, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bkt"), Key: aws.String("stream"), ChecksumMode: types.ChecksumModeEnabled})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(out.Body); err != nil || string(got) != data || out.ChecksumSHA256 == nil || out.ContentEncoding != nil {
			t.Errorf("%d bytes: got %d, %v, %v", size, len(got), out.ContentEncoding, err)
		}
	}
	if len(kinds) != 3 || kinds[2] != streamingUnsignedTrailer {
		t.Errorf("the SDK sent %v", kinds)
	}
}
