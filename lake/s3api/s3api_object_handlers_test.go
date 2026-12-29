package s3api

import (
	"bytes"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	testData = "0123456789abcdefghij" // in chunks of 8, 8 and 4 bytes
	testETag = "644be06dfc54061fd1e67f5ebbabcd58"
)

var testModified = time.Date(2026, 1, 2, 3, 4, 5, 678, time.UTC)

// testGateway is a gateway with the objects bkt/key, which holds testData, and
// bkt/empty.
type testGateway struct {
	*httptest.Server
	log     bytes.Buffer // read it only after closing the server
	store   *memoryStore
	seaweed *fakeSeaweed
	s3a     *S3ApiServer
}

func newTestGateway(t *testing.T) *testGateway {
	t.Helper()
	g := &testGateway{store: newMemoryStore(), seaweed: newFakeSeaweed(t)}
	server := g.seaweed.addServer(t, map[string]string{"1,a": testData[:8], "2,b": testData[8:16], "3,c": testData[16:]})
	for _, volume := range []string{"1", "2", "3"} {
		g.seaweed.move(volume, server)
	}
	if err := g.store.CreateBucket(t.Context(), "bkt"); err != nil {
		t.Fatal(err)
	}
	for key, object := range map[string]*ObjectMetadata{
		"key": {
			Size:         int64(len(testData)),
			ETag:         testETag,
			LastModified: testModified,
			Headers:      map[string]string{"Content-Type": "text/plain", "Cache-Control": "max-age=60"},
			UserMetadata: map[string]string{"owner": "alice", "city": "Huế"},
			Chunks:       []Chunk{{"1,a", 8}, {"2,b", 8}, {"3,c", 4}},
		},
		"empty": {ETag: "d41d8cd98f00b204e9800998ecf8427e", LastModified: testModified},
	} {
		if err := g.store.PutObject(t.Context(), "bkt", key, object, nil); err != nil {
			t.Fatal(err)
		}
	}
	g.s3a = &S3ApiServer{log: slog.New(slog.NewTextHandler(&g.log, nil)), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Server = httptest.NewServer(g.s3a.newRouter())
	t.Cleanup(g.Close)
	return g
}

// filesLeft returns the number of files on a volume once those that nothing
// refers to are deleted.
func (g *testGateway) filesLeft(t *testing.T, volume *fakeVolume) int {
	t.Helper()
	g.s3a.deleteGarbage(t.Context(), time.Now().Add(garbageDelay))
	return volume.stored()
}

// do sends a request. Its headers are pairs of a name and a value.
func (g *testGateway) do(t *testing.T, method, uri string, headers ...string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, g.URL+uri, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Add(headers[i], headers[i+1])
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, uri, err)
	}
	return resp, string(body)
}

func TestReadObject(t *testing.T) {
	g := newTestGateway(t)
	object := map[string]string{
		"Accept-Ranges":       "bytes",
		"Cache-Control":       "max-age=60",
		"Content-Length":      "20",
		"Content-Range":       "",
		"Content-Type":        "text/plain",
		"Etag":                `"` + testETag + `"`,
		"Last-Modified":       "Fri, 02 Jan 2026 03:04:05 GMT",
		"X-Amz-Meta-Owner":    "alice",
		"X-Amz-Meta-City":     "=?UTF-8?b?SHXhur8=?=",
		"Content-Disposition": "",
	}
	with := func(changes ...string) map[string]string {
		h := maps.Clone(object)
		for i := 0; i < len(changes); i += 2 {
			h[changes[i]] = changes[i+1]
		}
		return h
	}
	for _, tt := range []struct {
		uri, byteRange string
		status         int
		body           string
		headers        map[string]string
	}{
		{"/bkt/key", "", 200, testData, object},
		{"/bkt/key", "bytes=2-5", 206, "2345", with("Content-Length", "4", "Content-Range", "bytes 2-5/20")},
		{"/bkt/key", "bytes=6-17", 206, testData[6:18], with("Content-Length", "12", "Content-Range", "bytes 6-17/20")},
		{"/bkt/key?response-content-type=a/b&response-content-disposition=attachment&x-id=GetObject", "", 200, testData,
			with("Content-Type", "a/b", "Content-Disposition", "attachment")},
		{"/bkt/empty", "", 200, "", map[string]string{"Content-Length": "0", "Content-Type": "binary/octet-stream"}},
	} {
		for _, method := range []string{"GET", "HEAD"} {
			resp, body := g.do(t, method, tt.uri, "Range", tt.byteRange)
			if want := map[string]string{"GET": tt.body}[method]; resp.StatusCode != tt.status || body != want {
				t.Errorf("%s %s %s: status %d, body %q; want %d, %q", method, tt.uri, tt.byteRange, resp.StatusCode, body, tt.status, want)
			}
			for name, want := range tt.headers {
				if got := resp.Header.Get(name); got != want {
					t.Errorf("%s %s %s: %s = %q, want %q", method, tt.uri, tt.byteRange, name, got, want)
				}
			}
		}
	}
}

// Some clients look for the names of user metadata in lower case only, which
// net/http does not show.
func TestUserMetadataNamesAreLowerCase(t *testing.T) {
	w := httptest.NewRecorder()
	r := &s3Request{Request: httptest.NewRequest("GET", "/bkt/key", nil)}
	setObjectHeaders(w.Header(), r, &ObjectMetadata{UserMetadata: map[string]string{"owner": "alice"}})
	if _, ok := w.Header()["x-amz-meta-owner"]; !ok {
		t.Errorf("headers: %v", w.Header())
	}
}

func TestReadObjectErrors(t *testing.T) {
	g := newTestGateway(t)
	for _, tt := range []struct {
		uri     string
		headers []string
		want    *s3Error
	}{
		{"/bkt/none", nil, ErrNoSuchKey},
		{"/bkt/none", []string{"If-Match", "*"}, ErrNoSuchKey},
		{"/none/key", nil, ErrNoSuchBucket},
		{"/bkt/key", []string{"Range", "bytes=20-"}, errInvalidRange},
		{"/bkt/empty", []string{"Range", "bytes=0-"}, errInvalidRange},
		{"/bkt/key", []string{"If-Match", `"other"`}, errPreconditionFailed},
		{"/bkt/key", []string{"X-Amz-Expected-Bucket-Owner", "123456789012"}, errNotImplemented},
		{"/bkt/key", []string{"X-Amz-Server-Side-Encryption-Customer-Algorithm", "AES256"}, errNotImplemented},
	} {
		resp, body := g.do(t, "GET", tt.uri, tt.headers...)
		if resp.StatusCode != tt.want.Status || !strings.Contains(body, "<Code>"+tt.want.Code+"</Code>") {
			t.Errorf("GET %s %v: status %d, %s; want %s", tt.uri, tt.headers, resp.StatusCode, body, tt.want.Code)
		}
		if resp.Header.Get("ETag") != "" {
			t.Errorf("GET %s %v: the error has an ETag", tt.uri, tt.headers)
		}
		contentRange := ""
		if tt.want == errInvalidRange {
			contentRange = map[string]string{"/bkt/key": "bytes */20", "/bkt/empty": "bytes */0"}[tt.uri]
		}
		if got := resp.Header.Get("Content-Range"); got != contentRange {
			t.Errorf("GET %s %v: Content-Range = %q, want %q", tt.uri, tt.headers, got, contentRange)
		}
		if resp, body := g.do(t, "HEAD", tt.uri, tt.headers...); resp.StatusCode != tt.want.Status || body != "" {
			t.Errorf("HEAD %s %v: status %d, body %q; want %d", tt.uri, tt.headers, resp.StatusCode, body, tt.want.Status)
		}
	}
}

func TestReadObjectNotModified(t *testing.T) {
	g := newTestGateway(t)
	resp, body := g.do(t, "GET", "/bkt/key", "If-None-Match", `"`+testETag+`"`)
	if resp.StatusCode != http.StatusNotModified || body != "" {
		t.Errorf("status %d, body %q", resp.StatusCode, body)
	}
	for name, want := range map[string]string{"ETag": `"` + testETag + `"`, "Cache-Control": "max-age=60", "Content-Type": ""} {
		if got := resp.Header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestCheckConditions(t *testing.T) {
	const (
		same   = "Fri, 02 Jan 2026 03:04:05 GMT"
		before = "Fri, 02 Jan 2026 03:04:04 GMT"
		after  = "Fri, 02 Jan 2026 03:04:06 GMT"
	)
	for _, tt := range []struct {
		headers []string
		want    int
	}{
		{nil, 200},
		{[]string{"If-Match", `"etag"`}, 200},
		{[]string{"If-Match", `etag`}, 200},
		{[]string{"If-Match", `*`}, 200},
		{[]string{"If-Match", `"a", "etag"`}, 200},
		{[]string{"If-Match", `"a"`, "If-Match", `"etag"`}, 200},
		{[]string{"If-Match", `"a"`}, 412},
		{[]string{"If-Match", `W/"etag"`}, 412},
		{[]string{"If-Unmodified-Since", same}, 200},
		{[]string{"If-Unmodified-Since", after}, 200},
		{[]string{"If-Unmodified-Since", before}, 412},
		{[]string{"If-Unmodified-Since", "yesterday"}, 200},
		{[]string{"If-None-Match", `"etag"`}, 304},
		{[]string{"If-None-Match", `W/"etag"`}, 304},
		{[]string{"If-None-Match", `*`}, 304},
		{[]string{"If-None-Match", `"a", "b"`}, 200},
		{[]string{"If-Modified-Since", before}, 200},
		{[]string{"If-Modified-Since", same}, 304},
		{[]string{"If-Modified-Since", after}, 304},
		{[]string{"If-Modified-Since", "yesterday"}, 200},
		// The combinations in the AWS documentation of GetObject.
		{[]string{"If-Match", `"etag"`, "If-Unmodified-Since", before}, 200},
		{[]string{"If-None-Match", `"etag"`, "If-Modified-Since", before}, 304},
		{[]string{"If-None-Match", `"a"`, "If-Modified-Since", after}, 200},
		{[]string{"If-Match", `"a"`, "If-None-Match", `"etag"`}, 412},
		{[]string{"If-Match", `"etag"`, "If-None-Match", `"etag"`}, 304},
	} {
		h := http.Header{}
		for i := 0; i < len(tt.headers); i += 2 {
			h.Add(tt.headers[i], tt.headers[i+1])
		}
		if got := checkConditions(h, &ObjectMetadata{ETag: "etag", LastModified: testModified}); got != tt.want {
			t.Errorf("%v: %d, want %d", tt.headers, got, tt.want)
		}
	}
}

func TestIfRange(t *testing.T) {
	g := newTestGateway(t)
	for ifRange, want := range map[string]int{
		`"` + testETag + `"`:            206,
		`"other"`:                       200,
		"Fri, 02 Jan 2026 03:04:05 GMT": 206,
		"Fri, 02 Jan 2026 03:04:04 GMT": 200,
	} {
		if resp, _ := g.do(t, "GET", "/bkt/key", "Range", "bytes=0-1", "If-Range", ifRange); resp.StatusCode != want {
			t.Errorf("If-Range %s: status %d, want %d", ifRange, resp.StatusCode, want)
		}
	}
}

func TestParseRange(t *testing.T) {
	const huge = "99999999999999999999"
	for _, tt := range []struct {
		header         string
		offset, length int64
		partial        bool
		err            error
	}{
		{"", 0, 10, false, nil},
		{"bytes=0-0", 0, 1, true, nil},
		{"bytes=3-5", 3, 3, true, nil},
		{"Bytes=3-5", 3, 3, true, nil},
		{"bytes=3-", 3, 7, true, nil},
		{"bytes=0-9", 0, 10, true, nil},
		{"bytes=3-10", 3, 7, true, nil},
		{"bytes=3-" + huge, 3, 7, true, nil},
		{"bytes=-3", 7, 3, true, nil},
		{"bytes=-10", 0, 10, true, nil},
		{"bytes=-" + huge, 0, 10, true, nil},
		{"bytes=10-", 0, 0, false, errInvalidRange},
		{"bytes=" + huge + "-", 0, 0, false, errInvalidRange},
		{"bytes=-0", 0, 0, false, errInvalidRange},
		{"bytes=5-3", 0, 10, false, nil},
		{"bytes=0-1,3-4", 0, 10, false, nil},
		{"bytes=0-" + huge + ",3-4", 0, 10, false, nil},
		{"bytes=-", 0, 10, false, nil},
		{"bytes=", 0, 10, false, nil},
		{"bytes=a-b", 0, 10, false, nil},
		{"bytes=+1-2", 0, 10, false, nil},
		{"bytes=--2", 0, 10, false, nil},
		{"items=0-1", 0, 10, false, nil},
	} {
		offset, length, partial, err := parseRange(tt.header, 10)
		if offset != tt.offset || length != tt.length || partial != tt.partial || err != tt.err {
			t.Errorf("%q: %d, %d, %v, %v; want %d, %d, %v, %v", tt.header, offset, length, partial, err, tt.offset, tt.length, tt.partial, tt.err)
		}
	}
}

// Every range must give the same bytes as slicing the data, wherever it starts
// and ends in the chunks.
func TestReadObjectEveryRange(t *testing.T) {
	g := newTestGateway(t)
	for from := range len(testData) {
		for to := from; to < len(testData); to++ {
			byteRange := "bytes=" + strconv.Itoa(from) + "-" + strconv.Itoa(to)
			if resp, body := g.do(t, "GET", "/bkt/key", "Range", byteRange); resp.StatusCode != 206 || body != testData[from:to+1] {
				t.Errorf("%s: status %d, body %q", byteRange, resp.StatusCode, body)
			}
		}
	}
}

func TestReadObjectSDK(t *testing.T) {
	g := newTestGateway(t)
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(g.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider("A", "S", ""),
	})
	head, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String("bkt"), Key: aws.String("key")})
	if err != nil {
		t.Fatal(err)
	}
	if *head.ContentLength != 20 || head.Metadata["owner"] != "alice" || !head.LastModified.Equal(testModified.Truncate(time.Second)) {
		t.Errorf("HeadObject: %+v", head)
	}
	object, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bkt"), Key: aws.String("key"), Range: aws.String("bytes=-4")})
	if err != nil {
		t.Fatal(err)
	}
	defer object.Body.Close()
	if body, err := io.ReadAll(object.Body); err != nil || string(body) != "ghij" || *object.ContentRange != "bytes 16-19/20" {
		t.Errorf("GetObject: %q, %v, %+v", body, err, object)
	}
}
