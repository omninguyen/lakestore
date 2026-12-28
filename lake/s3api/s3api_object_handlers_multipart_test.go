package s3api

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	store := g.store.(*memoryStore)
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.uploads[[3]string{"bkt", "new", strings.TrimPrefix(query, "uploadId=")}]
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
		if volume.stored() != tt.files {
			t.Errorf("part %d: %d files, want %d", tt.number, volume.stored(), tt.files)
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
	if volume.stored() != 0 {
		t.Errorf("%d files are left", volume.stored())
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
		{"copy", "/bkt/new?partNumber=1&" + query, "x-amz-copy-source", "/bkt/key", "NotImplemented"},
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
	if parts := g.upload(query).parts; len(parts) != 0 || volume.stored() != 0 {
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

func (s partHook) PutPart(ctx context.Context, bucket, key, uploadID string, part *PartMetadata) (*PartMetadata, error) {
	replaced, err := s.MetadataStore.PutPart(ctx, bucket, key, uploadID, part)
	return replaced, s.after(err)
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
	if volume.stored() != 0 {
		t.Errorf("%d files are left after the upload was aborted", volume.stored())
	}

	volume.fail = nil
	query = g.createUpload(t)
	s3a := &S3ApiServer{log: newTestLog(t), metadata: partHook{g.store, func(error) error { return errors.New("connection lost") }}, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	resp, body = g.put(t, "/bkt/new?partNumber=1&"+query, "data")
	checkPut(t, "unknown outcome", resp, body, "InternalError")
	if g.upload(query).parts[1] == nil || volume.stored() != 1 {
		t.Errorf("the part lost its data: %d files", volume.stored())
	}
}

func TestMultipartUploadSDK(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	s3a := &S3ApiServer{log: newTestLog(t), iam: testIAM(t), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(g.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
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
	if _, err := client.AbortMultipartUpload(t.Context(), abort); err != nil || volume.stored() != 0 {
		t.Errorf("AbortMultipartUpload: %v, %d files are left", err, volume.stored())
	}
	var missing *types.NoSuchUpload
	if _, err := client.AbortMultipartUpload(t.Context(), abort); !errors.As(err, &missing) {
		t.Errorf("AbortMultipartUpload again: %v", err)
	}
}
