package s3api

import (
	"cmp"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// createUpload starts a multipart upload of bkt/new and returns the query that
// names it.
func (g *testGateway) createUpload(t *testing.T, headers ...string) string {
	t.Helper()
	resp, body := g.send(t, "POST", "/bkt/new?uploads", "", headers...)
	var result initiateMultipartUploadResult
	if err := xml.Unmarshal([]byte(body), &result); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, %s", resp.StatusCode, body)
	}
	return "uploadId=" + result.UploadID
}

// upload returns what the store has of the upload that a query names.
func (g *testGateway) upload(query string) *memoryUpload {
	g.store.mu.Lock()
	defer g.store.mu.Unlock()
	return g.store.uploads[[3]string{"bkt", "new", strings.TrimPrefix(query, "uploadId=")}]
}

func TestCreateMultipartUpload(t *testing.T) {
	g := newTestGateway(t)
	for _, tt := range []struct {
		name                   string
		headers                []string
		algorithm, kind, error string
	}{
		{"no checksum", nil, "", "", ""},
		{"CRC32", []string{"x-amz-checksum-algorithm", "CRC32"}, "CRC32", "COMPOSITE", ""},
		{"CRC32 of the object", []string{"x-amz-checksum-algorithm", "crc32", "x-amz-checksum-type", "full_object"}, "CRC32", "FULL_OBJECT", ""},
		{"CRC64NVME", []string{"x-amz-checksum-algorithm", "CRC64NVME"}, "CRC64NVME", "FULL_OBJECT", ""},
		{"SHA256", []string{"x-amz-checksum-algorithm", "SHA256", "x-amz-checksum-type", "COMPOSITE"}, "SHA256", "COMPOSITE", ""},

		{"composite CRC64NVME", []string{"x-amz-checksum-algorithm", "CRC64NVME", "x-amz-checksum-type", "COMPOSITE"}, "", "", "InvalidRequest"},
		{"SHA256 of the object", []string{"x-amz-checksum-algorithm", "SHA256", "x-amz-checksum-type", "FULL_OBJECT"}, "", "", "InvalidRequest"},
		{"unknown type", []string{"x-amz-checksum-algorithm", "CRC32", "x-amz-checksum-type", "x"}, "", "", "InvalidRequest"},
		{"type only", []string{"x-amz-checksum-type", "FULL_OBJECT"}, "", "", "InvalidRequest"},
		{"unknown algorithm", []string{"x-amz-checksum-algorithm", "CRC16"}, "", "", "InvalidRequest"},
		{"XXHash", []string{"x-amz-checksum-algorithm", "XXHASH3"}, "", "", "NotImplemented"},
		{"encryption", []string{"x-amz-server-side-encryption", "AES256"}, "", "", "NotImplemented"},
		{"too much metadata", []string{"x-amz-meta-a", strings.Repeat("v", maxMetadataSize)}, "", "", "MetadataTooLarge"},
	} {
		headers := append([]string{"Content-Type", "image/png", "x-amz-meta-City", "Huế"}, tt.headers...)
		if tt.error != "" {
			resp, body := g.send(t, "POST", "/bkt/new?uploads", "", headers...)
			checkPut(t, tt.name, resp, body, tt.error)
			continue
		}
		resp, body := g.send(t, "POST", "/bkt/new?uploads=", "", headers...)
		var result initiateMultipartUploadResult
		if err := xml.Unmarshal([]byte(body), &result); err != nil || resp.StatusCode != http.StatusOK || result.Bucket != "bkt" || result.Key != "new" {
			t.Errorf("%s: status %d, %s, %v", tt.name, resp.StatusCode, body, err)
		}
		upload := g.upload(result.UploadID)
		if upload == nil {
			t.Fatalf("%s: no upload %q", tt.name, result.UploadID)
		}
		if got := upload.metadata; !maps.Equal(got.Headers, map[string]string{"Content-Type": "image/png"}) || !maps.Equal(got.UserMetadata, map[string]string{"city": "Huế"}) ||
			got.ChecksumAlgorithm != tt.algorithm || got.ChecksumType != tt.kind || time.Since(got.Initiated) > time.Minute {
			t.Errorf("%s: stored %+v", tt.name, got)
		}
		if resp.Header.Get("x-amz-checksum-algorithm") != tt.algorithm || resp.Header.Get("x-amz-checksum-type") != tt.kind {
			t.Errorf("%s: response %v", tt.name, resp.Header)
		}
	}
	if resp, body := g.send(t, "POST", "/other/new?uploads", ""); resp.StatusCode != http.StatusNotFound || !strings.Contains(body, "NoSuchBucket") {
		t.Errorf("missing bucket: status %d, %s", resp.StatusCode, body)
	}
}

func TestNewUploadID(t *testing.T) {
	last := ""
	for i := range 100 {
		id := newUploadID(testModified.Add(time.Duration(i) * time.Millisecond))
		if !uploadIDFormat.MatchString(id) || id <= last {
			t.Errorf("upload ID %q after %q", id, last)
		}
		last = id
	}
	if newUploadID(testModified) == newUploadID(testModified) {
		t.Error("two uploads have the same ID")
	}
}

// The ID comes from the client, and must not become part of a database key
// unless it can be the ID of an upload.
func TestUploadID(t *testing.T) {
	valid := newUploadID(testModified)
	for _, id := range []string{valid, "", "x", valid + "0", valid[1:], strings.ToUpper(valid), valid + "\n", "/" + valid[1:], strings.Repeat("0", 5000)} {
		r := &s3Request{Request: httptest.NewRequest("DELETE", "/bkt/key?"+url.Values{"uploadId": {id}}.Encode(), nil)}
		if got, err := r.uploadID(); (err == nil) != (id == valid) || err == nil && got != id {
			t.Errorf("%.40q: %q, %v", id, got, err)
		}
	}
}

func TestUploadPart(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	query := g.createUpload(t)
	data := randomData(2*testChunkSize + 1)
	for _, tt := range []struct{ number, size, files int }{
		{2, 1, 1},
		{1, len(data), 4},
		{10000, 0, 4},
		{2, testChunkSize + 1, 5}, // the first part 2 is gone
		{1, 5, 3},
	} {
		data := data[:tt.size]
		resp, body := g.put(t, fmt.Sprintf("/bkt/new?partNumber=%d&%s", tt.number, query), data)
		checkPut(t, "part", resp, body, "")
		part := g.upload(query).parts[tt.number]
		if part == nil || part.Number != tt.number || part.Size != int64(tt.size) || part.ETag != md5Hex(data) || time.Since(part.LastModified) > time.Minute {
			t.Errorf("part %d: %+v", tt.number, part)
		}
		if resp.Header.Get("ETag") != `"`+md5Hex(data)+`"` || resp.Header.Get("x-amz-checksum-crc64nvme") != part.Checksum.Value {
			t.Errorf("part %d: response %v", tt.number, resp.Header)
		}
		if left := g.filesLeft(t, volume); left != tt.files {
			t.Errorf("part %d: %d files, want %d", tt.number, left, tt.files)
		}
	}
	if len(g.upload(query).parts) != 3 {
		t.Errorf("parts %v", g.upload(query).parts)
	}
	if resp, _ := g.do(t, "GET", "/bkt/new"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("the object is there before the upload is complete: status %d", resp.StatusCode)
	}

	if resp, body := g.send(t, "DELETE", "/bkt/new?"+query, ""); resp.StatusCode != http.StatusNoContent || body != "" {
		t.Errorf("abort: status %d, %s", resp.StatusCode, body)
	}
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
	resp, body := g.send(t, "DELETE", "/bkt/new?"+query, "")
	checkPut(t, "abort again", resp, body, "NoSuchUpload")
}

func TestUploadPartChecksums(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	const (
		data   = "123456789"
		crc32  = "y/Q5Jg=="
		nvme   = "rosUhgp5mIg="
		sha256 = "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="
	)
	for _, tt := range []struct {
		name            string
		upload, headers []string
		sent, stored    string // algorithm and value
		code            string
	}{
		{"none", nil, nil, "crc64nvme " + nvme, "CRC64NVME " + nvme, ""},
		{"none chosen", nil, []string{"x-amz-checksum-crc32", crc32}, "crc32 " + crc32, "CRC64NVME " + nvme, ""},
		{"none sent", []string{"x-amz-checksum-algorithm", "SHA256"}, nil, "sha256 " + sha256, "SHA256 " + sha256, ""},
		{"as chosen", []string{"x-amz-checksum-algorithm", "CRC32"}, []string{"x-amz-checksum-crc32", crc32}, "crc32 " + crc32, "CRC32 " + crc32, ""},
		{"not as chosen", []string{"x-amz-checksum-algorithm", "SHA256"}, []string{"x-amz-checksum-crc32", crc32}, "", "", "InvalidRequest"},
		{"wrong", []string{"x-amz-checksum-algorithm", "CRC32"}, []string{"x-amz-checksum-crc32", "AAAAAA=="}, "", "", "BadDigest"},
		{"wrong, none chosen", nil, []string{"x-amz-checksum-crc32", "AAAAAA=="}, "", "", "BadDigest"},
	} {
		query := g.createUpload(t, tt.upload...)
		resp, body := g.put(t, "/bkt/new?partNumber=1&"+query, data, tt.headers...)
		checkPut(t, tt.name, resp, body, tt.code)
		part := g.upload(query).parts[1]
		if tt.code != "" {
			if part != nil {
				t.Errorf("%s: stored %+v", tt.name, part)
			}
			continue
		}
		algorithm, value, _ := strings.Cut(tt.sent, " ")
		if got := resp.Header.Get("x-amz-checksum-" + algorithm); got != value {
			t.Errorf("%s: response %v", tt.name, resp.Header)
		}
		if got := part.Checksum.Algorithm + " " + part.Checksum.Value; got != tt.stored {
			t.Errorf("%s: stored %s", tt.name, got)
		}
	}
}

func TestUploadPartRefused(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	query := g.createUpload(t)
	for _, tt := range []struct{ name, uri, header, value, code string }{
		{"part 0", "/bkt/new?partNumber=0&" + query, "", "", "InvalidArgument"},
		{"part 10001", "/bkt/new?partNumber=10001&" + query, "", "", "InvalidArgument"},
		{"no number", "/bkt/new?partNumber=&" + query, "", "", "InvalidArgument"},
		{"invalid ID", "/bkt/new?partNumber=1&uploadId=../x", "", "", "NoSuchUpload"},
		{"unknown ID", "/bkt/new?partNumber=1&uploadId=" + newUploadID(testModified), "", "", "NoSuchUpload"},
		{"another key", "/bkt/other?partNumber=1&" + query, "", "", "NoSuchUpload"},
		{"another bucket", "/other/new?partNumber=1&" + query, "", "", "NoSuchBucket"},
		{"range of a copy", "/bkt/new?partNumber=1&" + query, "x-amz-copy-source-range", "bytes=0-1", "NotImplemented"},
		{"wrong MD5", "/bkt/new?partNumber=1&" + query, "Content-MD5", "1B2M2Y8AsgTpgAmY7PhCfg==", "BadDigest"},
	} {
		headers := []string{tt.header, tt.value}
		if tt.header == "" {
			headers = nil
		}
		resp, body := g.put(t, tt.uri, "data", headers...)
		checkPut(t, tt.name, resp, body, tt.code)
	}
	resp, body := g.sendRaw(t, "PUT /bkt/new?partNumber=1&"+query+" HTTP/1.1\r\nHost: h\r\nContent-Length: 5368709121\r\n\r\n", false)
	checkPut(t, "too large", resp, body, "EntityTooLarge")
	if parts := g.upload(query).parts; len(parts) != 0 || g.filesLeft(t, volume) != 0 {
		t.Errorf("stored %v, %d files", parts, volume.stored())
	}
	if resp, body := g.send(t, "DELETE", "/bkt/new?uploadId=../x", ""); !strings.Contains(body, "NoSuchUpload") {
		t.Errorf("abort with an invalid ID: status %d, %s", resp.StatusCode, body)
	}
	if resp, body := g.send(t, "DELETE", "/bkt/new?"+query, "", "x-amz-expected-bucket-owner", "1"); !strings.Contains(body, "NotImplemented") {
		t.Errorf("abort with an expected owner: status %d, %s", resp.StatusCode, body)
	}
}

// partHook changes what happens when a part is added to an upload.
type partHook struct {
	MetadataStore
	after func(error) error
}

func (s partHook) PutPart(ctx context.Context, bucket, key, uploadID string, part *PartMetadata) error {
	return s.after(s.MetadataStore.PutPart(ctx, bucket, key, uploadID, part))
}

func TestUploadPartCommit(t *testing.T) {
	g := newTestGateway(t)
	query := ""
	volume := g.seaweed.addVolume(t, "7", func(int) int {
		g.send(t, "DELETE", "/bkt/new?"+query, "") // while the part is on its way
		return 0
	})
	query = g.createUpload(t)
	resp, body := g.put(t, "/bkt/new?partNumber=1&"+query, "data")
	checkPut(t, "aborted meanwhile", resp, body, "NoSuchUpload")
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left after the upload was aborted", left)
	}

	volume.fail = nil
	query = g.createUpload(t)
	s3a := &S3ApiServer{log: newTestLog(t), metadata: partHook{g.store, func(error) error { return errors.New("connection lost") }}, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	resp, body = g.put(t, "/bkt/new?partNumber=1&"+query, "data")
	checkPut(t, "unknown outcome", resp, body, "InternalError")
	if g.upload(query).parts[1] == nil || g.filesLeft(t, volume) != 1 {
		t.Errorf("the part lost its data: %d files", volume.stored())
	}
}

func TestCompleteMultipartUploadSDK(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	s3a := &S3ApiServer{log: newTestLog(t), iam: testIAM(t), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	srv := httptest.NewTLSServer(s3a.newRouter())
	defer srv.Close()
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		HTTPClient:   srv.Client(),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
	bucket, key := aws.String("bkt"), aws.String("a//b <ảnh>+1")
	data := randomData(testPartSize + 1)
	for _, algorithm := range []types.ChecksumAlgorithm{"", types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc64nvme} {
		upload, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: bucket, Key: key, ChecksumAlgorithm: algorithm})
		if err != nil {
			t.Fatal(err)
		}
		var parts []types.CompletedPart
		for i, body := range []string{data[:testPartSize], data[testPartSize:]} {
			number := aws.Int32(int32(i + 1))
			part, err := client.UploadPart(t.Context(), &s3.UploadPartInput{Bucket: bucket, Key: key, UploadId: upload.UploadId, PartNumber: number, Body: strings.NewReader(body), ChecksumAlgorithm: algorithm})
			if err != nil {
				t.Fatal(err)
			}
			parts = append(parts, types.CompletedPart{PartNumber: number, ETag: part.ETag, ChecksumCRC32: part.ChecksumCRC32, ChecksumCRC64NVME: part.ChecksumCRC64NVME})
		}
		result, err := client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{Bucket: bucket, Key: key, UploadId: upload.UploadId, MpuObjectSize: aws.Int64(int64(len(data))), MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
		if err != nil || *result.Key != *key || *result.Location != srv.URL+"/bkt/a//b%20%3C%E1%BA%A3nh%3E%2B1" {
			t.Fatalf("CompleteMultipartUpload with %q: %+v, %v", algorithm, result, err)
		}
		object, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: bucket, Key: key, ChecksumMode: types.ChecksumModeEnabled})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(object.Body); err != nil || string(got) != data || *object.ETag != *result.ETag {
			t.Errorf("GetObject with %q: %d bytes, %v", algorithm, len(got), err)
		}
		object.Body.Close()
	}
}

func TestMultipartUploadSDK(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	client := g.signedClient(t)
	bucket, key := aws.String("bkt"), aws.String("a//b ảnh+1")
	upload, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: bucket, Key: key, ChecksumAlgorithm: types.ChecksumAlgorithmCrc32})
	if err != nil || *upload.Key != *key || upload.ChecksumType != types.ChecksumTypeComposite {
		t.Fatalf("CreateMultipartUpload: %+v, %v", upload, err)
	}
	data := randomData(testChunkSize + 1)
	part, err := client.UploadPart(t.Context(), &s3.UploadPartInput{Bucket: bucket, Key: key, UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader(data)})
	if err != nil || *part.ETag != `"`+md5Hex(data)+`"` || part.ChecksumCRC32 == nil || volume.stored() != 2 {
		t.Errorf("UploadPart: %+v, %v", part, err)
	}
	abort := &s3.AbortMultipartUploadInput{Bucket: bucket, Key: key, UploadId: upload.UploadId}
	if _, err := client.AbortMultipartUpload(t.Context(), abort); err != nil || g.filesLeft(t, volume) != 0 {
		t.Errorf("AbortMultipartUpload: %v, %d files are left", err, volume.stored())
	}
	var missing *types.NoSuchUpload
	if _, err := client.AbortMultipartUpload(t.Context(), abort); !errors.As(err, &missing) {
		t.Errorf("AbortMultipartUpload again: %v", err)
	}
}

const testPartSize = minPartSize

// uploadParts uploads data in parts with the given numbers, all of the smallest
// size but the last one, and returns the list of them for a completion.
func (g *testGateway) uploadParts(t *testing.T, query, data string, numbers ...int) []completedPart {
	t.Helper()
	var list []completedPart
	for i, number := range numbers {
		part := data[i*testPartSize:]
		if i < len(numbers)-1 {
			part = part[:testPartSize]
		}
		resp, body := g.put(t, fmt.Sprintf("/bkt/new?partNumber=%d&%s", number, query), part)
		checkPut(t, "part", resp, body, "")
		completed := completedPart{PartNumber: number, ETag: resp.Header.Get("ETag")}
		for algorithm := range checksumAlgorithms {
			if value := resp.Header.Get("x-amz-checksum-" + strings.ToLower(algorithm)); value != "" {
				completed.Checksums = []checksumElement{{xml.Name{Local: "Checksum" + algorithm}, value}}
			}
		}
		list = append(list, completed)
	}
	return list
}

func (g *testGateway) complete(t *testing.T, query string, list []completedPart, headers ...string) (*http.Response, string) {
	t.Helper()
	body, err := xml.Marshal(completeMultipartUpload{Parts: list})
	if err != nil {
		t.Fatal(err)
	}
	return g.send(t, "POST", "/bkt/new?"+query, string(body), headers...)
}

func checkCompleted(t *testing.T, name string, resp *http.Response, body string) *completeMultipartUploadResult {
	t.Helper()
	var result struct {
		XMLName                                   xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CompleteMultipartUploadResult"`
		Location, Bucket, Key, ETag, ChecksumType string
		Checksums                                 []checksumElement `xml:",any"`
	}
	if err := xml.Unmarshal([]byte(body), &result); err != nil || resp.StatusCode != http.StatusOK || len(result.Checksums) != 1 {
		t.Fatalf("%s: status %d, %s", name, resp.StatusCode, body)
	}
	return &completeMultipartUploadResult{Location: result.Location, Bucket: result.Bucket, Key: result.Key, ETag: result.ETag, Checksum: result.Checksums[0], ChecksumType: result.ChecksumType}
}

func TestCompleteMultipartUpload(t *testing.T) {
	data := randomData(2*testPartSize + 77)
	md5s := ""
	for _, part := range []string{data[:testPartSize], data[testPartSize : 2*testPartSize], data[2*testPartSize:]} {
		sum := md5.Sum([]byte(part))
		md5s += string(sum[:])
	}
	composite := func(algorithm string) string {
		sums := ""
		for _, part := range []string{data[:testPartSize], data[testPartSize : 2*testPartSize], data[2*testPartSize:]} {
			sum, _ := base64.StdEncoding.DecodeString(checksumOf(algorithm, part).Value)
			sums += string(sum)
		}
		return checksumOf(algorithm, sums).Value + "-3"
	}
	for _, tt := range []struct{ algorithm, kind, want string }{
		{"", "", checksumOf("CRC64NVME", data).Value},
		{"CRC64NVME", "FULL_OBJECT", checksumOf("CRC64NVME", data).Value},
		{"CRC32", "FULL_OBJECT", checksumOf("CRC32", data).Value},
		{"CRC32C", "COMPOSITE", composite("CRC32C")},
		{"SHA256", "COMPOSITE", composite("SHA256")},
	} {
		name := tt.algorithm + " " + tt.kind
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		headers := []string{"Content-Type", "image/png", "x-amz-meta-city", "Huế"}
		if tt.algorithm != "" {
			headers = append(headers, "x-amz-checksum-algorithm", tt.algorithm, "x-amz-checksum-type", tt.kind)
		}
		query := g.createUpload(t, headers...)
		list := g.uploadParts(t, query, data, 1, 2, 3)
		g.put(t, "/bkt/new?partNumber=9&"+query, "not listed")
		files := volume.stored()

		algorithm := cmp.Or(tt.algorithm, "CRC64NVME")
		resp, body := g.complete(t, query, list, "x-amz-mp-object-size", strconv.Itoa(len(data)), "x-amz-checksum-type", cmp.Or(tt.kind, "FULL_OBJECT"), "x-amz-checksum-"+algorithm, tt.want)
		result := checkCompleted(t, name, resp, body)
		etag := `"` + md5Hex(md5s) + `-3"`
		if result.Location != g.URL+"/bkt/new" || result.Bucket != "bkt" || result.Key != "new" || result.ETag != etag {
			t.Errorf("%s: %s", name, body)
		}
		if result.Checksum.XMLName.Local != "Checksum"+algorithm || result.Checksum.Value != tt.want || result.ChecksumType != cmp.Or(tt.kind, "FULL_OBJECT") {
			t.Errorf("%s: %s, want the checksum %s", name, body, tt.want)
		}
		if left := g.filesLeft(t, volume); left != files-1 {
			t.Errorf("%s: %d files, there were %d with the part that is not listed", name, left, files)
		}

		resp, body = g.send(t, "GET", "/bkt/new", "", "x-amz-checksum-mode", "ENABLED")
		if resp.StatusCode != http.StatusOK || body != data {
			t.Errorf("%s: GET has status %d and %d bytes", name, resp.StatusCode, len(body))
		}
		for header, want := range map[string]string{"ETag": etag, "Content-Type": "image/png", "x-amz-meta-city": "=?UTF-8?b?SHXhur8=?=", "x-amz-checksum-type": cmp.Or(tt.kind, "FULL_OBJECT"), "x-amz-checksum-" + algorithm: tt.want} {
			if got := resp.Header.Get(header); got != want {
				t.Errorf("%s: %s is %q, want %q", name, header, got, want)
			}
		}

		// The client asks again if it lost the answer.
		again, repeated := g.complete(t, query, list, "If-None-Match", "*")
		if again.StatusCode != http.StatusOK || repeated == "" || checkCompleted(t, name, again, repeated).ETag != etag {
			t.Errorf("%s: status %d the second time, %s", name, again.StatusCode, repeated)
		}
		g.put(t, "/bkt/new", "other")
		resp, body = g.complete(t, query, list)
		checkPut(t, name+" after another write", resp, body, "NoSuchUpload")
	}
}

func TestCompleteMultipartUploadRefused(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	data := randomData(testPartSize + 77)
	size := strconv.Itoa(len(data))
	none := g.createUpload(t)
	parts := g.uploadParts(t, none, data, 2, 5)
	crc32 := g.createUpload(t, "x-amz-checksum-algorithm", "CRC32")
	crc32Parts := g.uploadParts(t, crc32, data, 1, 2)
	full := g.createUpload(t, "x-amz-checksum-algorithm", "CRC32", "x-amz-checksum-type", "FULL_OBJECT")
	fullParts := g.uploadParts(t, full, data, 1, 2)
	gap := g.createUpload(t, "x-amz-checksum-algorithm", "CRC32")
	gapParts := g.uploadParts(t, gap, data, 1, 3)
	small := g.createUpload(t)
	g.put(t, "/bkt/new?partNumber=1&"+small, data[:testPartSize-1])
	g.put(t, "/bkt/new?partNumber=2&"+small, "x")

	// change returns a list whose second part is different.
	change := func(list []completedPart, f func(*completedPart)) []completedPart {
		list = slices.Clone(list)
		f(&list[1])
		return list
	}
	wrongChecksum := []checksumElement{{xml.Name{Local: "ChecksumCRC32"}, "AAAAAA=="}}
	for _, tt := range []struct {
		name, query string
		list        []completedPart
		headers     []string
		code        string
	}{
		{"no parts", none, nil, nil, "MalformedXML"},
		{"wrong order", none, []completedPart{parts[1], parts[0]}, nil, "InvalidPartOrder"},
		{"twice the same", none, []completedPart{parts[0], parts[0]}, nil, "InvalidPartOrder"},
		{"missing part", none, change(parts, func(p *completedPart) { p.PartNumber = 6 }), nil, "InvalidPart"},
		{"other data", none, change(parts, func(p *completedPart) { p.ETag = parts[0].ETag }), nil, "InvalidPart"},
		{"no ETag", none, change(parts, func(p *completedPart) { p.ETag = "" }), nil, "InvalidPart"},
		{"small part", small, []completedPart{{PartNumber: 1, ETag: md5Hex(data[:testPartSize-1])}, {PartNumber: 2, ETag: md5Hex("x")}}, nil, "EntityTooSmall"},
		{"wrong size", none, parts, []string{"x-amz-mp-object-size", "77"}, "InvalidRequest"},
		{"unknown upload", "uploadId=" + newUploadID(testModified), parts, nil, "NoSuchUpload"},
		{"invalid upload", "uploadId=x", parts, nil, "NoSuchUpload"},
		{"not there", none, parts, []string{"If-Match", `"x"`}, "NoSuchKey"},
		{"unknown header", none, parts, []string{"x-amz-other", "x"}, "NotImplemented"},

		{"no checksum of a part", crc32, change(crc32Parts, func(p *completedPart) { p.Checksums = nil }), nil, "InvalidRequest"},
		{"wrong checksum of a part", crc32, change(crc32Parts, func(p *completedPart) { p.Checksums = wrongChecksum }), nil, "BadDigest"},
		{"wrong checksum of a part, whole object", full, change(fullParts, func(p *completedPart) { p.Checksums = wrongChecksum }), nil, "BadDigest"},
		{"gap", gap, gapParts, nil, "InternalError"},
		{"wrong checksum", crc32, crc32Parts, []string{"x-amz-checksum-crc32", "AAAAAA==-2"}, "BadDigest"},
		{"wrong checksum of the object", full, fullParts, []string{"x-amz-checksum-crc32", "AAAAAA=="}, "BadDigest"},
		{"other type", full, fullParts, []string{"x-amz-checksum-type", "COMPOSITE"}, "BadDigest"},
		{"other algorithm", crc32, crc32Parts, []string{"x-amz-checksum-sha1", "x"}, "InvalidRequest"},
		{"two checksums", crc32, crc32Parts, []string{"x-amz-checksum-sha1", "x", "x-amz-checksum-crc32", "x"}, "InvalidRequest"},
		{"wrong checksum, none chosen", none, parts, []string{"x-amz-checksum-crc64nvme", "AAAAAAAAAAA="}, "BadDigest"},
		{"SHA512, none chosen", none, parts, []string{"x-amz-checksum-sha512", "x"}, "InvalidRequest"},
	} {
		resp, body := g.complete(t, tt.query, tt.list, tt.headers...)
		checkPut(t, tt.name, resp, body, tt.code)
	}
	for _, body := range []string{"", "x", "<Other/>", "<CompleteMultipartUpload><Part><PartNumber>x</PartNumber></Part></CompleteMultipartUpload>"} {
		resp, answer := g.send(t, "POST", "/bkt/new?"+none, body)
		checkPut(t, body, resp, answer, "MalformedXML")
	}
	if resp, _ := g.do(t, "GET", "/bkt/new"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("there is an object: status %d", resp.StatusCode)
	}

	// After all that, the uploads must still be complete.
	for _, tt := range []struct {
		name, query string
		list        []completedPart
		headers     []string
	}{
		{"none chosen", none, change(parts, func(p *completedPart) { p.ETag = strings.Trim(p.ETag, `"`); p.Checksums = wrongChecksum }), []string{"x-amz-checksum-sha1", "ignored", "x-amz-mp-object-size", size, "If-None-Match", "*"}},
		{"composite", crc32, crc32Parts, nil},
		{"checksum of the parts is optional", full, []completedPart{{PartNumber: 1, ETag: fullParts[0].ETag}, {PartNumber: 2, ETag: fullParts[1].ETag}}, nil},
		{"one small part", small, []completedPart{{PartNumber: 2, ETag: md5Hex("x")}}, nil},
	} {
		resp, body := g.complete(t, tt.query, tt.list, tt.headers...)
		checkCompleted(t, tt.name, resp, body)
	}
	resp, body := g.complete(t, gap, gapParts, "If-None-Match", "*")
	checkPut(t, "there already", resp, body, "PreconditionFailed")
}

func TestObjectChecksum(t *testing.T) {
	upload := &UploadMetadata{ChecksumAlgorithm: "CRC32", ChecksumType: compositeChecksum}
	for value, ok := range map[string]bool{"abcdef==": true, "abcdef==-2": true, "abcdef==-3": false, "": false, "xbcdef==": false} {
		h := http.Header{"X-Amz-Checksum-Crc32": {value}}
		if err := checkObjectChecksum(h, upload, &Checksum{"CRC32", "abcdef==-2"}); (err == nil) != ok {
			t.Errorf("%q: %v", value, err)
		}
	}
}

func TestCompleteTooManyChunks(t *testing.T) {
	part := func(chunks int) *PartMetadata {
		return &PartMetadata{Number: 1, ETag: md5Hex(""), Checksum: checksumOf(defaultChecksum, ""), Chunks: make([]Chunk, chunks)}
	}
	if _, err := joinParts(http.Header{}, &UploadMetadata{}, []*PartMetadata{part(maxObjectChunks - 1), part(1)}); err != nil {
		t.Errorf("at the limit: %v", err)
	}
	if _, err := joinParts(http.Header{}, &UploadMetadata{}, []*PartMetadata{part(maxObjectChunks), part(1)}); err != errEntityTooLarge {
		t.Errorf("above the limit: %v", err)
	}
}

func TestCompleteUnknownOutcome(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	query := g.createUpload(t)
	list := g.uploadParts(t, query, "data", 1)
	g.put(t, "/bkt/new?partNumber=2&"+query, "not listed")
	s3a := &S3ApiServer{log: newTestLog(t), metadata: completionHook{g.store}, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	resp, body := g.complete(t, query, list)
	checkPut(t, "unknown outcome", resp, body, "InternalError")
	if left := g.filesLeft(t, volume); left != 1 {
		t.Errorf("%d files, want that of the listed part", left)
	}
	resp, body = g.complete(t, query, list)
	checkCompleted(t, "again", resp, body)
}

// completionHook loses the answer of the store after it has written an object.
type completionHook struct{ MetadataStore }

func (s completionHook) CompleteUpload(ctx context.Context, bucket, key, uploadID string, complete func([]*PartMetadata, *ObjectMetadata) (*ObjectMetadata, error)) error {
	if err := s.MetadataStore.CompleteUpload(ctx, bucket, key, uploadID, complete); err != nil {
		return err
	}
	return errors.New("connection lost")
}

func TestListParts(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	query := g.createUpload(t)
	for _, number := range []int{4, 1, 10000, 2} {
		resp, body := g.put(t, fmt.Sprintf("/bkt/new?partNumber=%d&%s", number, query), strings.Repeat("x", number))
		checkPut(t, "part", resp, body, "")
	}
	for _, tt := range []struct {
		query         string
		want          []int
		marker, limit int
		next          int
		truncated     bool
	}{
		{"", []int{1, 2, 4, 10000}, 0, 1000, 10000, false},
		{"&max-parts=4", []int{1, 2, 4, 10000}, 0, 4, 10000, false},
		{"&max-parts=3", []int{1, 2, 4}, 0, 3, 4, true},
		{"&max-parts=2&part-number-marker=1", []int{2, 4}, 1, 2, 4, true},
		{"&max-parts=2&part-number-marker=3", []int{4, 10000}, 3, 2, 10000, false},
		{"&part-number-marker=10000", nil, 10000, 1000, 10000, false},
		{"&max-parts=0", nil, 0, 0, 0, false},
		{"&max-parts=5000&x-id=ListParts", []int{1, 2, 4, 10000}, 0, 1000, 10000, false},
	} {
		resp, body := g.do(t, "GET", "/bkt/new?"+query+tt.query)
		var result listPartsResult
		if err := xml.Unmarshal([]byte(body), &result); err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d, %s, %v", tt.query, resp.StatusCode, body, err)
		}
		var numbers []int
		for _, part := range result.Parts {
			numbers = append(numbers, part.PartNumber)
		}
		if !slices.Equal(numbers, tt.want) || result.PartNumberMarker != tt.marker || result.MaxParts != tt.limit || result.NextPartNumberMarker != tt.next || result.IsTruncated != tt.truncated {
			t.Errorf("%s: %s", tt.query, body)
		}
		if result.Bucket != "bkt" || result.Key != "new" || "uploadId="+result.UploadID != query || result.StorageClass != "STANDARD" || strings.Contains(body, "<ChecksumType>") {
			t.Errorf("%s: %s", tt.query, body)
		}
	}
	part := g.upload(query).parts[2]
	part.LastModified = time.Date(2026, 1, 2, 3, 4, 5, 6789000, time.UTC)
	_, body := g.do(t, "GET", "/bkt/new?max-parts=1&part-number-marker=1&"+query)
	if want := `<Part><PartNumber>2</PartNumber><LastModified>2026-01-02T03:04:05.006Z</LastModified><ETag>&#34;` + md5Hex("xx") + `&#34;</ETag><Size>2</Size><ChecksumCRC64NVME>` + checksumOf("CRC64NVME", "xx").Value + `</ChecksumCRC64NVME></Part>`; !strings.Contains(body, want) {
		t.Errorf("%s, want %s", body, want)
	}

	chosen := g.createUpload(t, "x-amz-checksum-algorithm", "SHA256")
	if _, body := g.do(t, "GET", "/bkt/new?"+chosen); !strings.Contains(body, "<ChecksumAlgorithm>SHA256</ChecksumAlgorithm><ChecksumType>COMPOSITE</ChecksumType></ListPartsResult>") {
		t.Errorf("with a checksum: %s", body)
	}

	for _, tt := range []struct{ uri, code string }{
		{"/bkt/new?max-parts=x&" + query, "InvalidArgument"},
		{"/bkt/new?max-parts=-1&" + query, "InvalidArgument"},
		{"/bkt/new?part-number-marker=9999999999&" + query, "InvalidArgument"},
		{"/bkt/new?uploadId=x", "NoSuchUpload"},
		{"/bkt/other?" + query, "NoSuchUpload"},
		{"/other/new?" + query, "NoSuchBucket"},
	} {
		if resp, body := g.do(t, "GET", tt.uri); !strings.Contains(body, "<Code>"+tt.code+"<") {
			t.Errorf("%s: status %d, %s", tt.uri, resp.StatusCode, body)
		}
	}
	if _, body := g.do(t, "GET", "/bkt/new?"+query, "x-amz-expected-bucket-owner", "1"); !strings.Contains(body, "NotImplemented") {
		t.Errorf("with an expected owner: %s", body)
	}
}

// The keys are those of the examples in the API reference.
func TestListMultipartUploads(t *testing.T) {
	g := newTestGateway(t)
	started := time.Date(2026, 1, 2, 3, 4, 5, 6789000, time.UTC)
	id := func(n int) string { return newUploadID(started.Add(time.Duration(n) * time.Second)) }
	upload := func(key, id string) string {
		return "<Upload><Key>" + key + "</Key><UploadId>" + id + "</UploadId><Initiated>2026-01-02T03:04:05.006Z</Initiated><StorageClass>STANDARD</StorageClass></Upload>"
	}
	prefix := func(prefix string) string {
		return "<CommonPrefixes><Prefix>" + prefix + "</Prefix></CommonPrefixes>"
	}
	add := func(key, id string) {
		if err := g.store.CreateUpload(t.Context(), "bkt", key, id, &UploadMetadata{Initiated: started}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(query, want string) {
		t.Helper()
		resp, body := g.do(t, "GET", "/bkt?uploads"+query)
		want = xml.Header + `<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bkt</Bucket>` + want + "</ListMultipartUploadsResult>"
		if resp.StatusCode != http.StatusOK || body != want {
			t.Errorf("%s: status %d\n got %s\nwant %s", query, resp.StatusCode, body, want)
		}
	}
	check("", "<KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><Prefix></Prefix><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated>")

	old, second, other := id(0), id(1), id(2)
	add("my-movie.m2ts", second)
	add("my-movie.m2ts", old)
	add("photos/2006/March/sample.jpg", other)
	add("photos/2006/January/sample.jpg", other)
	movies := upload("my-movie.m2ts", old) + upload("my-movie.m2ts", second)
	check("&x-id=ListMultipartUploads", "<KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><Prefix></Prefix><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated>"+
		movies+upload("photos/2006/January/sample.jpg", other)+upload("photos/2006/March/sample.jpg", other))
	check("&max-uploads=1&delimiter=/", "<KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><NextKeyMarker>my-movie.m2ts</NextKeyMarker><NextUploadIdMarker>"+old+"</NextUploadIdMarker>"+
		"<Prefix></Prefix><Delimiter>/</Delimiter><MaxUploads>1</MaxUploads><IsTruncated>true</IsTruncated>"+upload("my-movie.m2ts", old))
	check("&delimiter=/&key-marker=my-movie.m2ts&upload-id-marker="+old, "<KeyMarker>my-movie.m2ts</KeyMarker><UploadIdMarker>"+old+"</UploadIdMarker>"+
		"<Prefix></Prefix><Delimiter>/</Delimiter><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated>"+upload("my-movie.m2ts", second)+prefix("photos/"))
	check("&delimiter=/&key-marker=my-movie.m2ts", "<KeyMarker>my-movie.m2ts</KeyMarker><UploadIdMarker></UploadIdMarker>"+
		"<Prefix></Prefix><Delimiter>/</Delimiter><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated>"+prefix("photos/"))
	check("&delimiter=/&prefix=photos/2006/&max-uploads=1", "<KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><NextKeyMarker>photos/2006/January/</NextKeyMarker>"+
		"<Prefix>photos/2006/</Prefix><Delimiter>/</Delimiter><MaxUploads>1</MaxUploads><IsTruncated>true</IsTruncated>"+prefix("photos/2006/January/"))
	check("&delimiter=/&prefix=photos/2006/&max-uploads=5000&key-marker=photos/2006/January/", "<KeyMarker>photos/2006/January/</KeyMarker><UploadIdMarker></UploadIdMarker>"+
		"<Prefix>photos/2006/</Prefix><Delimiter>/</Delimiter><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated>"+prefix("photos/2006/March/"))
	check("&prefix=my&upload-id-marker=x", "<KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker>"+ // ignored without a key
		"<Prefix>my</Prefix><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated>"+movies)

	add("ảnh+/a b", old)
	add("ảnh+/a c", old)
	check("&encoding-type=url&max-uploads=1&prefix=ảnh%2B&delimiter=%20&key-marker=x%20y", "<KeyMarker>x%20y</KeyMarker><UploadIdMarker></UploadIdMarker>"+
		"<Prefix>%E1%BA%A3nh%2B</Prefix><Delimiter>%20</Delimiter><MaxUploads>1</MaxUploads><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>"+prefix("%E1%BA%A3nh%2B/a%20"))
	check("&encoding-type=url&max-uploads=1&prefix=ảnh", "<KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><NextKeyMarker>%E1%BA%A3nh%2B/a%20b</NextKeyMarker><NextUploadIdMarker>"+old+"</NextUploadIdMarker>"+
		"<Prefix>%E1%BA%A3nh</Prefix><MaxUploads>1</MaxUploads><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>"+upload("%E1%BA%A3nh%2B/a%20b", old))

	query := g.createUpload(t, "x-amz-checksum-algorithm", "SHA256")
	if _, body := g.do(t, "GET", "/bkt/?uploads&prefix=new"); !strings.Contains(body, "<UploadId>"+strings.TrimPrefix(query, "uploadId=")+"</UploadId>") || !strings.Contains(body, "<ChecksumAlgorithm>SHA256</ChecksumAlgorithm><ChecksumType>COMPOSITE</ChecksumType></Upload>") {
		t.Errorf("with a checksum: %s", body)
	}
	for query, code := range map[string]string{
		"/bkt?uploads&max-uploads=0":                     "InvalidArgument",
		"/bkt?uploads&max-uploads=x":                     "InvalidArgument",
		"/bkt?uploads&encoding-type=x":                   "InvalidArgument",
		"/bkt?uploads&key-marker=a&upload-id-marker=%ff": "InvalidArgument",
		"/bkt?uploads&key-marker=%ff":                    "InvalidURI",
		"/other?uploads":                                 "NoSuchBucket",
	} {
		if resp, body := g.do(t, "GET", query); !strings.Contains(body, "<Code>"+code+"<") {
			t.Errorf("%s: status %d, %s", query, resp.StatusCode, body)
		}
	}
	if _, body := g.do(t, "GET", "/bkt?uploads", "x-amz-expected-bucket-owner", "1"); !strings.Contains(body, "NotImplemented") {
		t.Errorf("with an expected owner: %s", body)
	}
}

func TestListMultipartUploadsSDK(t *testing.T) {
	g := newTestGateway(t)
	client := g.signedClient(t)
	want := make(map[string]string) // the keys, by upload ID
	for i := range 25 {
		key := fmt.Sprintf("ảnh+%d", i%10)
		created, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: aws.String("bkt"), Key: &key})
		if err != nil {
			t.Fatal(err)
		}
		want[*created.UploadId] = key
	}
	got := make(map[string]string)
	pages := s3.NewListMultipartUploadsPaginator(client, &s3.ListMultipartUploadsInput{Bucket: aws.String("bkt"), MaxUploads: aws.Int32(4)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, upload := range page.Uploads {
			if got[*upload.UploadId] != "" {
				t.Errorf("%s is listed twice", *upload.UploadId)
			}
			got[*upload.UploadId] = *upload.Key
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("uploads: %v, want %v", got, want)
	}
}

func TestReadPart(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	data := randomData(2*testPartSize + 77)
	numbers := []int{2, 3, 7}
	parts := []string{data[:testPartSize], data[testPartSize : 2*testPartSize], data[2*testPartSize:]}
	query := g.createUpload(t, "x-amz-checksum-algorithm", "CRC32", "x-amz-checksum-type", "FULL_OBJECT")
	resp, body := g.complete(t, query, g.uploadParts(t, query, data, numbers...))
	etag := checkCompleted(t, "upload", resp, body).ETag

	check := func(name, wantBody, wantRange, wantParts, wantChecksum string, resp *http.Response, body string) {
		t.Helper()
		if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != wantRange || resp.Header.Get("x-amz-mp-parts-count") != wantParts ||
			resp.Header.Get("Content-Length") != strconv.Itoa(len(wantBody)) || resp.Header.Get("x-amz-checksum-crc32") != wantChecksum {
			t.Errorf("%s: status %d, %v", name, resp.StatusCode, resp.Header)
		}
		if resp.Request.Method == "GET" && body != wantBody {
			t.Errorf("%s: %d bytes of other data", name, len(body))
		}
		if kind := resp.Header.Get("x-amz-checksum-type"); (kind == "FULL_OBJECT") != (wantChecksum != "") {
			t.Errorf("%s: checksum type %q", name, kind)
		}
	}
	offset := 0
	for i, part := range parts {
		uri := fmt.Sprintf("/bkt/new?partNumber=%d&x-id=GetObject", numbers[i])
		contentRange := fmt.Sprintf("bytes %d-%d/%d", offset, offset+len(part)-1, len(data))
		for _, method := range []string{"GET", "HEAD"} {
			resp, body := g.do(t, method, uri, "x-amz-checksum-mode", "ENABLED", "If-Match", etag)
			check(method+" part", part, contentRange, "3", checksumOf("CRC32", part).Value, resp, body)
			resp, body = g.do(t, method, uri)
			check(method+" part without a checksum", part, contentRange, "3", "", resp, body)
		}
		resp, body := g.do(t, "GET", "/bkt/new", "x-amz-checksum-mode", "ENABLED", "Range", fmt.Sprintf("bytes=%d-%d", offset, offset+len(part)-1))
		check("range of a part", part, contentRange, "", checksumOf("CRC32", part).Value, resp, body)
		resp, body = g.do(t, "GET", "/bkt/new", "x-amz-checksum-mode", "ENABLED", "Range", fmt.Sprintf("bytes=%d-%d", offset, offset+len(part)-2))
		check("almost a part", part[:len(part)-1], fmt.Sprintf("bytes %d-%d/%d", offset, offset+len(part)-2, len(data)), "", "", resp, body)
		offset += len(part)
	}

	for _, tt := range []struct {
		name, uri string
		headers   []string
		status    int
		code      string
	}{
		{"missing part", "/bkt/new?partNumber=1", nil, 416, "InvalidPartNumber"},
		{"after the last part", "/bkt/new?partNumber=8", nil, 416, "InvalidPartNumber"},
		{"part 0", "/bkt/new?partNumber=0", nil, 400, "InvalidArgument"},
		{"no number", "/bkt/new?partNumber", nil, 400, "InvalidArgument"},
		{"with a range", "/bkt/new?partNumber=2", []string{"Range", "bytes=0-1"}, 400, "InvalidRequest"},
		{"changed", "/bkt/new?partNumber=2", []string{"If-Match", `"x"`}, 412, "PreconditionFailed"},
		{"part 2 of an object without parts", "/bkt/key?partNumber=2", nil, 416, "InvalidPartNumber"},
	} {
		resp, body := g.do(t, "GET", tt.uri, tt.headers...)
		if resp.StatusCode != tt.status || !strings.Contains(body, "<Code>"+tt.code+"<") || (resp.Header.Get("Content-Range") != "") != (tt.status == 416) {
			t.Errorf("%s: status %d, %v, %s", tt.name, resp.StatusCode, resp.Header, body)
		}
	}

	g.put(t, "/bkt/new", "whole", "x-amz-checksum-crc32", checksumOf("CRC32", "whole").Value)
	resp, body = g.do(t, "GET", "/bkt/new?partNumber=1", "x-amz-checksum-mode", "ENABLED")
	check("part 1 of an object without parts", "whole", "bytes 0-4/5", "", checksumOf("CRC32", "whole").Value, resp, body)
	g.put(t, "/bkt/new", "")
	if resp, body = g.do(t, "GET", "/bkt/new?partNumber=1"); resp.StatusCode != http.StatusOK || body != "" || resp.Header.Get("Content-Range") != "" {
		t.Errorf("part 1 of an empty object: status %d, %v", resp.StatusCode, resp.Header)
	}

	// The last part can be empty.
	query = g.createUpload(t, "x-amz-checksum-algorithm", "CRC32")
	resp, body = g.complete(t, query, g.uploadParts(t, query, data[:testPartSize], 1, 2))
	checkCompleted(t, "empty part", resp, body)
	resp, _ = g.do(t, "HEAD", "/bkt/new?partNumber=1", "x-amz-checksum-mode", "ENABLED")
	if got, want := resp.Header.Get("x-amz-checksum-crc32"), checksumOf("CRC32", parts[0]).Value; got != want || resp.Header.Get("x-amz-checksum-type") != "COMPOSITE" {
		t.Errorf("part of an object with a composite checksum: %v, want %s", resp.Header, want)
	}
	if resp, body = g.do(t, "GET", "/bkt/new?partNumber=2"); resp.StatusCode != http.StatusPartialContent || body != "" || resp.Header.Get("Content-Range") != "" || resp.Header.Get("x-amz-mp-parts-count") != "2" {
		t.Errorf("empty part: status %d, %v", resp.StatusCode, resp.Header)
	}
}
