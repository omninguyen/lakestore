package s3api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// put uploads data. The headers are pairs of a name and a value.
func (g *testGateway) put(t *testing.T, uri, data string, headers ...string) (*http.Response, string) {
	t.Helper()
	return g.send(t, "PUT", uri, data, headers...)
}

func (g *testGateway) send(t *testing.T, method, uri, data string, headers ...string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, g.URL+uri, strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Add(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(body)
}

// checkPut checks the S3 error code of a response, empty for success.
func checkPut(t *testing.T, name string, resp *http.Response, body, code string) {
	t.Helper()
	var got errorResponse
	if body != "" {
		if err := xml.Unmarshal([]byte(body), &got); err != nil {
			t.Errorf("%s: %q: %v", name, body, err)
		}
	}
	if got.Code != code || code == "" && resp.StatusCode != http.StatusOK {
		t.Errorf("%s: status %d, %s; want code %q", name, resp.StatusCode, body, code)
	}
}

func md5Hex(data string) string {
	sum := md5.Sum([]byte(data))
	return hex.EncodeToString(sum[:])
}

func randomData(size int) string {
	data := make([]byte, size)
	random := rand.NewChaCha8([32]byte{1})
	random.Read(data)
	return string(data)
}

func TestPutObjectSizes(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	data := randomData(6*testChunkSize + 5)
	files := 0
	for _, tt := range []struct{ size, chunks int }{{0, 0}, {1, 1}, {testChunkSize - 1, 1}, {testChunkSize, 1}, {testChunkSize + 1, 2}, {len(data), 7}} {
		data := data[:tt.size]
		resp, body := g.put(t, "/bkt/new", data)
		checkPut(t, "put", resp, body, "")
		if etag := resp.Header.Get("ETag"); etag != `"`+md5Hex(data)+`"` {
			t.Errorf("%d bytes: ETag %s", tt.size, etag)
		}
		object, err := g.store.GetObject(t.Context(), "bkt", "new")
		if err != nil || object.Size != int64(tt.size) || len(object.Chunks) != tt.chunks || time.Since(object.LastModified) > time.Minute {
			t.Errorf("%d bytes: %+v, %v", tt.size, object, err)
		}
		if resp, got := g.do(t, "GET", "/bkt/new"); got != data || resp.Header.Get("Content-Type") != "binary/octet-stream" {
			t.Errorf("%d bytes: got %d other bytes, %v", tt.size, len(got), resp.Header)
		}
		files += tt.chunks
	}
	if volume.stored() != files || volume.uploads != files {
		t.Errorf("%d files after %d uploads, want %d", volume.stored(), volume.uploads, files)
	}
	if left := g.filesLeft(t, volume); left != 7 {
		t.Errorf("%d files are left with those of the last object", left)
	}
	if volume.most < 2 || volume.most > parallelUploads {
		t.Errorf("%d uploads at the same time", volume.most)
	}
}

func TestPutObjectMetadata(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	headers := map[string]string{
		"Cache-Control":       "no-cache",
		"Content-Disposition": `attachment; filename="ảnh.png"`,
		"Content-Encoding":    "gzip",
		"Content-Language":    "vi",
		"Content-Type":        "image/png",
		"Expires":             "Thu, 01 Dec 2030 16:00:00 GMT",
	}
	args := []string{
		"X-Amz-Meta-City", "=?UTF-8?B?SHXhur8=?=", "x-amz-meta-raw", "Huế", "x-amz-meta-list", "a", "x-amz-meta-list", "b", "x-amz-meta-odd", "=?x",
		"x-amz-acl", "bucket-owner-full-control", "x-amz-storage-class", "STANDARD", "x-amz-request-payer", "requester", "x-amz-checksum-algorithm", "CRC32C",
	}
	for name, value := range headers {
		args = append(args, name, value)
	}
	resp, body := g.put(t, "/bkt/new", "data", args...)
	checkPut(t, "put", resp, body, "")
	object, err := g.store.GetObject(t.Context(), "bkt", "new")
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(object.Headers, headers) {
		t.Errorf("headers %v", object.Headers)
	}
	if want := map[string]string{"city": "Huế", "raw": "Huế", "list": "a,b", "odd": "=?x"}; !maps.Equal(object.UserMetadata, want) {
		t.Errorf("user metadata %v", object.UserMetadata)
	}

	for name, tt := range map[string]struct{ header, value, code string }{
		"largest user metadata":  {"x-amz-meta-a", strings.Repeat("v", maxMetadataSize-1), ""},
		"too much user metadata": {"x-amz-meta-a", strings.Repeat("v", maxMetadataSize), "MetadataTooLarge"},
		"largest header":         {"Cache-Control", strings.Repeat("v", maxMetadataSize-len("Cache-Control")), ""},
		"too large header":       {"Cache-Control", strings.Repeat("v", maxMetadataSize), "MetadataTooLarge"},
		"Latin-1":                {"Content-Disposition", "caf\xe9", "InvalidArgument"},
	} {
		resp, body := g.put(t, "/bkt/new", "data", tt.header, tt.value)
		checkPut(t, name, resp, body, tt.code)
	}
}

// The checksums of "123456789" are the check values of the algorithms.
func TestPutObjectChecksums(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	const data = "123456789"
	for algorithm, sum := range map[string]string{
		"CRC32":     "cbf43926",
		"CRC32C":    "e3069283",
		"CRC64NVME": "ae8b14860a799888",
		"MD5":       "25f9e794323b453885f5181f1b624d0b",
		"SHA1":      "f7c3bc1d808e04732adf679965ccc34ca7ae3441",
		"SHA256":    "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225",
		"SHA512":    "d9e6762dd1c8eaf6d61b3c6192fc408d4d6d5f1176d0c29169bc24e71c3f274ad27fcd5811b313d681f7e55ec02d73d499c95455b6b5bb503acf574fba8ffe85",
	} {
		raw, _ := hex.DecodeString(sum)
		value, header := base64.StdEncoding.EncodeToString(raw), "x-amz-checksum-"+strings.ToLower(algorithm)
		resp, body := g.put(t, "/bkt/new", data, header, value, "x-amz-sdk-checksum-algorithm", algorithm)
		checkPut(t, algorithm, resp, body, "")
		if resp.Header.Get(header) != value || resp.Header.Get("x-amz-checksum-type") != "FULL_OBJECT" {
			t.Errorf("%s: response %v", algorithm, resp.Header)
		}
		for _, method := range []string{"GET", "HEAD"} {
			if resp, _ := g.do(t, method, "/bkt/new", "x-amz-checksum-mode", "ENABLED"); resp.Header.Get(header) != value || resp.Header.Get("x-amz-checksum-type") != "FULL_OBJECT" {
				t.Errorf("%s %s: %v", method, algorithm, resp.Header)
			}
		}
		// Of a part of the object, the checksum would be wrong.
		for _, headers := range [][]string{nil, {"x-amz-checksum-mode", "ENABLED", "Range", "bytes=1-2"}} {
			if resp, _ := g.do(t, "GET", "/bkt/new", headers...); resp.Header.Get(header) != "" {
				t.Errorf("%s: GET with %v has a checksum", algorithm, headers)
			}
		}
		resp, body = g.put(t, "/bkt/new", data+"0", header, value)
		checkPut(t, algorithm+" of other data", resp, body, "BadDigest")
	}
	resp, _ := g.put(t, "/bkt/new", data)
	if got := resp.Header.Get("x-amz-checksum-crc64nvme"); got != "rosUhgp5mIg=" {
		t.Errorf("without a checksum: %q", got)
	}
	// Objects written before there were checksums have none.
	if resp, body := g.do(t, "GET", "/bkt/key", "x-amz-checksum-mode", "ENABLED"); body != testData || resp.Header.Get("x-amz-checksum-type") != "" {
		t.Errorf("object without a checksum: %v", resp.Header)
	}
}

func TestPutObjectRefused(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	sum := sha256.Sum256([]byte("other"))
	const crc32, crc32OfOther = "rfNj1Q==", "AAAAAA=="
	for _, tt := range []struct {
		name    string
		late    bool // whether the data has to be read to find out
		code    string
		headers []string
	}{
		{"MD5", true, "BadDigest", []string{"Content-MD5", "XUFAKrxLKna5cZ2REBfFkg=="}},
		{"SHA-256", true, "XAmzContentSHA256Mismatch", []string{"x-amz-content-sha256", hex.EncodeToString(sum[:])}},
		{"CRC32", true, "BadDigest", []string{"x-amz-checksum-crc32", crc32OfOther}},

		{"invalid MD5", false, "InvalidDigest", []string{"Content-MD5", "abc"}},
		{"short MD5", false, "InvalidDigest", []string{"Content-MD5", "AAAA"}},
		{"empty MD5", false, "InvalidDigest", []string{"Content-MD5", ""}},
		{"invalid SHA-256", false, "InvalidArgument", []string{"x-amz-content-sha256", "abc"}},
		{"invalid checksum", false, "InvalidRequest", []string{"x-amz-checksum-crc32", "abc"}},
		{"short checksum", false, "InvalidRequest", []string{"x-amz-checksum-crc32", "AAAA"}},
		{"empty checksum", false, "InvalidRequest", []string{"x-amz-checksum-crc32", ""}},
		{"two checksums", false, "InvalidRequest", []string{"x-amz-checksum-crc32", crc32, "x-amz-checksum-crc32c", crc32}},
		{"XXHash", false, "NotImplemented", []string{"x-amz-checksum-xxhash64", "AAAAAAAAAAA="}},
		{"algorithm alone", false, "InvalidRequest", []string{"x-amz-sdk-checksum-algorithm", "CRC32"}},
		{"other algorithm", false, "BadDigest", []string{"x-amz-sdk-checksum-algorithm", "SHA1", "x-amz-checksum-crc32", crc32}},
		{"Signature Version 4A", false, "NotImplemented", []string{"x-amz-content-sha256", "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD"}},
		{"unexpected trailer", false, "InvalidRequest", []string{"x-amz-trailer", "x-amz-checksum-crc32"}},
		{"missing trailer", false, "InvalidRequest", []string{"x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"}},
		{"other trailer", false, "NotImplemented", []string{"x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "x-amz-decoded-content-length", "4", "x-amz-trailer", "crc32"}},
		{"XXHash trailer", false, "NotImplemented", []string{"x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "x-amz-decoded-content-length", "4", "x-amz-trailer", "x-amz-checksum-xxhash3"}},
		{"trailer and checksum", false, "InvalidRequest", []string{"x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "x-amz-decoded-content-length", "4", "x-amz-trailer", "x-amz-checksum-crc32", "x-amz-checksum-crc32", crc32}},
		{"no decoded length", false, "MissingContentLength", []string{"x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"}},
		{"invalid decoded length", false, "MissingContentLength", []string{"x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "x-amz-decoded-content-length", "-1"}},
		{"too large when decoded", false, "EntityTooLarge", []string{"x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "x-amz-decoded-content-length", "5368709121"}},
		{"not chunked", false, "IncompleteBody", []string{"x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "x-amz-decoded-content-length", "4"}},
		{"aws-chunked", false, "NotImplemented", []string{"Content-Encoding", "gzip, AWS-chunked"}},

		{"public", false, "AccessControlListNotSupported", []string{"x-amz-acl", "public-read"}},
		{"grant", false, "AccessControlListNotSupported", []string{"x-amz-grant-read", "id=1"}},
		{"storage class", false, "InvalidStorageClass", []string{"x-amz-storage-class", "GLACIER"}},
		{"copy", false, "NotImplemented", []string{"x-amz-copy-source", "/bkt/key"}},
		{"encryption", false, "NotImplemented", []string{"x-amz-server-side-encryption", "AES256"}},
		{"tags", false, "NotImplemented", []string{"x-amz-tagging", "a=b"}},
		{"object lock", false, "NotImplemented", []string{"x-amz-object-lock-mode", "GOVERNANCE"}},
		{"owner", false, "NotImplemented", []string{"x-amz-expected-bucket-owner", "1"}},

		{"exists", false, "PreconditionFailed", []string{"If-None-Match", "*"}},
		{"has changed", false, "PreconditionFailed", []string{"If-Match", `"` + md5Hex("x") + `"`}},
		{"other ETag", false, "NotImplemented", []string{"If-None-Match", `"abc"`}},
		{"modified since", false, "NotImplemented", []string{"If-Modified-Since", "Thu, 01 Dec 2030 16:00:00 GMT"}},
		{"unmodified since", false, "NotImplemented", []string{"If-Unmodified-Since", "Thu, 01 Dec 2030 16:00:00 GMT"}},
	} {
		uploads := volume.uploads
		resp, body := g.put(t, "/bkt/key", "data", tt.headers...)
		checkPut(t, tt.name, resp, body, tt.code)
		if late := volume.uploads != uploads; late != tt.late {
			t.Errorf("%s: read the data: %v, want %v", tt.name, late, tt.late)
		}
	}
	resp, body := g.put(t, "/bkt/new", "data", "If-Match", "*")
	checkPut(t, "missing", resp, body, "NoSuchKey")
	resp, body = g.put(t, "/other/new", "data")
	checkPut(t, "missing bucket", resp, body, "NoSuchBucket")

	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
	if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
		t.Errorf("the object is now %q", body)
	}

	for _, headers := range [][]string{{"If-None-Match", "*"}, {"If-Match", md5Hex("data")}, {"If-Match", `"` + md5Hex("data") + `"`}, {"If-Match", "*"}} {
		resp, body := g.put(t, "/bkt/conditional", "data", headers...)
		checkPut(t, fmt.Sprint(headers), resp, body, "")
	}
}

// sendRaw sends a request as is and returns the response. With hangUp, there is
// nothing more to come.
func (g *testGateway) sendRaw(t *testing.T, request string, hangUp bool) (*http.Response, string) {
	t.Helper()
	conn, err := net.Dial("tcp", g.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	io.WriteString(conn, request)
	if hangUp {
		conn.(*net.TCPConn).CloseWrite()
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp, string(body)
}

func setForTest(t *testing.T, d *time.Duration, value time.Duration) {
	old := *d
	*d = value
	t.Cleanup(func() { *d = old })
}

func TestPutObjectLength(t *testing.T) {
	setForTest(t, &bodyTimeout, 100*time.Millisecond)
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	const start = "PUT /bkt/key HTTP/1.1\r\nHost: h\r\n"
	big := fmt.Sprintf("Content-Length: %d\r\n\r\n", 2*testChunkSize) + strings.Repeat("x", testChunkSize+1)
	for _, tt := range []struct {
		name, rest string
		hangUp     bool
		code       string
	}{
		{"no length", "\r\n", false, "MissingContentLength"},
		{"chunked", "Transfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n", false, "MissingContentLength"},
		{"too large", "Content-Length: 5368709121\r\n\r\n", false, "EntityTooLarge"},
		{"cut short", "Content-Length: 5\r\n\r\ndata", true, "IncompleteBody"},
		{"second chunk cut short", big, true, "IncompleteBody"},
		{"stalled", "Content-Length: 5\r\n\r\ndata", false, "RequestTimeout"},
		{"second chunk stalled", big, false, "RequestTimeout"},
	} {
		resp, body := g.sendRaw(t, start+tt.rest, tt.hangUp)
		checkPut(t, tt.name, resp, body, tt.code)
	}
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
	if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
		t.Errorf("the object is now %q", body)
	}
}

// The timeout is for the client, not for what comes after its data.
func TestPutObjectSlowStorage(t *testing.T) {
	setForTest(t, &bodyTimeout, 50*time.Millisecond)
	for _, data := range []string{"", "data"} {
		g := newTestGateway(t)
		g.seaweed.addVolume(t, "7", nil).delay = 100 * time.Millisecond
		g.replaceStore(t, func(put func() error) error { time.Sleep(100 * time.Millisecond); return put() })
		resp, body := g.put(t, "/bkt/new", data)
		checkPut(t, fmt.Sprintf("%q", data), resp, body, "")
	}
}

func TestPutObjectRetries(t *testing.T) {
	setForTest(t, &retryDelay, time.Millisecond)
	data := randomData(2*testChunkSize + 1)
	for name, first := range map[string]func(*testing.T, *fakeSeaweed) *fakeVolume{
		"refused": func(t *testing.T, f *fakeSeaweed) *fakeVolume {
			f.move("6", closedServer())
			f.writable = append(f.writable, "6")
			return nil
		},
		"full": func(t *testing.T, f *fakeSeaweed) *fakeVolume {
			return f.addVolume(t, "6", func(int) int { return 500 })
		},
		"read-only": func(t *testing.T, f *fakeSeaweed) *fakeVolume {
			return f.addVolume(t, "6", func(int) int { return 409 })
		},
		"overloaded": func(t *testing.T, f *fakeSeaweed) *fakeVolume {
			return f.addVolume(t, "6", func(int) int { return 429 })
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTestGateway(t)
			bad := first(t, g.seaweed)
			good := g.seaweed.addVolume(t, "7", nil)
			g.seaweed.addVolume(t, "8", nil)
			resp, body := g.put(t, "/bkt/new", data)
			checkPut(t, name, resp, body, "")
			if _, got := g.do(t, "GET", "/bkt/new"); got != data {
				t.Errorf("got %d other bytes", len(got))
			}
			if bad != nil && (bad.stored() == 0 || g.filesLeft(t, bad) != 0) {
				t.Errorf("%d files are left on the bad server", bad.stored())
			}
			if good.stored() == 0 {
				t.Error("nothing is stored on the good server")
			}
		})
	}
}

func TestPutObjectStorageFails(t *testing.T) {
	setForTest(t, &retryDelay, time.Millisecond)
	data := randomData(6 * testChunkSize)
	for name, tt := range map[string]struct {
		fail   func(upload int) int
		change func(*testGateway)
		code   string
	}{
		"no upload works": {fail: func(int) int { return 500 }, code: "ServiceUnavailable"},
		"overloaded":      {fail: func(int) int { return 503 }, code: "SlowDown"},
		"too many":        {fail: func(int) int { return 429 }, code: "SlowDown"},
		"fails halfway": {fail: func(upload int) int {
			if upload >= 3 {
				return 500
			}
			return 0
		}, code: "ServiceUnavailable"},
		"no volumes": {change: func(g *testGateway) { g.seaweed.writable = nil }, code: "ServiceUnavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTestGateway(t)
			volume := g.seaweed.addVolume(t, "7", tt.fail)
			if tt.change != nil {
				tt.change(g)
			}
			resp, body := g.put(t, "/bkt/key", data)
			checkPut(t, name, resp, body, tt.code)
			if left := g.filesLeft(t, volume); left != 0 {
				t.Errorf("%d files are left", left)
			}
			if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
				t.Errorf("the object is now %d bytes", len(body))
			}
			g.Close()
			if log := g.log.String(); !strings.Contains(log, "level=ERROR") {
				t.Errorf("the reason is not in the log: %s", log)
			}
		})
	}
}

func TestPutObjectMasterDown(t *testing.T) {
	setForTest(t, &retryDelay, time.Millisecond)
	_, _, err := newVolumeClient(closedServer()).upload(t.Context(), strings.NewReader("data"), 4)
	if !errors.Is(err, errServiceUnavailable) {
		t.Error(err)
	}
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// Files that are being written when the client leaves must not be forgotten.
func TestUploadCanceled(t *testing.T) {
	f := newFakeSeaweed(t)
	volume := f.addVolume(t, "7", nil)
	volume.delay = 50 * time.Millisecond
	c := newTestVolumeClient(f.master)
	ctx, cancel := context.WithCancel(t.Context())
	read := 0
	chunks, unused, err := c.upload(ctx, readerFunc(func(p []byte) (int, error) {
		if read += len(p); read == 3*testChunkSize {
			time.Sleep(volume.delay / 2) // the data of the first two has arrived
			cancel()
		}
		return len(p), nil
	}), 20*testChunkSize)
	if !errors.Is(err, context.Canceled) || read != 3*testChunkSize {
		t.Errorf("upload: %v after %d bytes", err, read)
	}
	time.Sleep(2 * volume.delay)
	if volume.uploads < 2 || len(chunks)+len(unused) != volume.stored() {
		t.Errorf("%d chunks and %d unused, but %d files of %d", len(chunks), len(unused), volume.stored(), volume.uploads)
	}
}

// storeHook changes what happens when an object is written.
type storeHook struct {
	MetadataStore
	put func(put func() error) error
}

func (s storeHook) PutObject(ctx context.Context, bucket, key string, object *ObjectMetadata, check func(*ObjectMetadata) error) error {
	return s.put(func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return s.MetadataStore.PutObject(ctx, bucket, key, object, check)
	})
}

// replaceStore has put called for every object that is written from now on.
func (g *testGateway) replaceStore(t *testing.T, put func(put func() error) error) {
	s3a := &S3ApiServer{log: newTestLog(t), metadata: storeHook{g.store, put}, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
}

func TestPutObjectCommit(t *testing.T) {
	for _, tt := range []struct {
		name  string
		put   func(store MetadataStore, put func() error) error
		code  string
		files int
	}{
		{"another client was faster", func(store MetadataStore, put func() error) error {
			if err := store.PutObject(context.Background(), "bkt", "new", &ObjectMetadata{ETag: "x"}, nil); err != nil {
				return err
			}
			return put()
		}, "PreconditionFailed", 0},
		{"the outcome is unknown", func(_ MetadataStore, put func() error) error {
			put()
			return errors.New("connection lost")
		}, "InternalError", 1},
	} {
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		g.replaceStore(t, func(put func() error) error { return tt.put(g.store, put) })
		resp, body := g.put(t, "/bkt/new", "data", "If-None-Match", "*")
		checkPut(t, tt.name, resp, body, tt.code)
		if left := g.filesLeft(t, volume); left != tt.files {
			t.Errorf("%s: %d files are left, want %d", tt.name, left, tt.files)
		}
	}
}

func TestPutObjectSDK(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	s3a := &S3ApiServer{log: newTestLog(t), iam: testIAM(t), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(g.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
	data := randomData(testChunkSize + 1)
	for _, algorithm := range append(types.ChecksumAlgorithm("").Values(), "") {
		if algorithm == types.ChecksumAlgorithmMd5 || strings.HasPrefix(string(algorithm), "XXHASH") {
			continue // the SDK cannot compute them
		}
		key := aws.String("sdk/" + string(algorithm))
		_, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("bkt"), Key: key, Body: bytes.NewReader([]byte(data)), ChecksumAlgorithm: algorithm, Metadata: map[string]string{"City": "Hue"}})
		if err != nil {
			t.Errorf("PutObject %s: %v", algorithm, err)
			continue
		}
		out, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bkt"), Key: key, ChecksumMode: types.ChecksumModeEnabled})
		if err != nil {
			t.Errorf("GetObject %s: %v", algorithm, err)
			continue
		}
		got, err := io.ReadAll(out.Body) // the SDK checks the checksum
		if err != nil || string(got) != data || out.Metadata["city"] != "Hue" || out.ChecksumType != types.ChecksumTypeFullObject {
			t.Errorf("GetObject %s: %d bytes, %v, %v", algorithm, len(got), out.Metadata, err)
		}
	}
	presigned, err := s3.NewPresignClient(client).PresignPutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("bkt"), Key: aws.String("presigned"), ContentType: aws.String("text/plain")})
	if err != nil {
		t.Fatal(err)
	}
	resp, body := g.put(t, strings.TrimPrefix(presigned.URL, g.URL), "data", "Content-Type", "text/plain")
	checkPut(t, "presigned", resp, body, "")
}
