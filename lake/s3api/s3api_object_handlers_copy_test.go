package s3api

import (
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// copy copies an object. The source is as in the header.
func (g *testGateway) copy(t *testing.T, uri, source string, headers ...string) (*http.Response, string) {
	t.Helper()
	return g.do(t, "PUT", uri, append([]string{"x-amz-copy-source", source}, headers...)...)
}

// checkCopied checks the answer to a copy, and that it describes the object.
func (g *testGateway) checkCopied(t *testing.T, name, key string, resp *http.Response, body string) *ObjectMetadata {
	t.Helper()
	checkPut(t, name, resp, body, "")
	var result copyObjectResult
	if err := xml.Unmarshal([]byte(body), &result); err != nil {
		t.Fatalf("%s: %s: %v", name, body, err)
	}
	object, err := g.store.GetObject(t.Context(), "bkt", key)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	for _, want := range []string{
		"<ETag>&#34;" + object.ETag + "&#34;</ETag>",
		"<LastModified>" + formatTime(object.LastModified) + "</LastModified>",
		"<ChecksumType>FULL_OBJECT</ChecksumType>",
		"<Checksum" + object.Checksum.Algorithm + ">" + object.Checksum.Value + "</Checksum" + object.Checksum.Algorithm + ">",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("%s: %s is not in %s", name, want, body)
		}
	}
	if result.XMLName.Space != xmlNamespace || time.Since(object.LastModified) > time.Minute || object.UploadID != "" || object.Parts != nil {
		t.Errorf("%s: %s, %+v", name, body, object)
	}
	return object
}

func TestCopyObject(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	if err := g.store.CreateBucket(t.Context(), "bkt2"); err != nil {
		t.Fatal(err)
	}
	data := randomData(3*testChunkSize + 5)
	resp, body := g.put(t, "/bkt2/a//b%20%E1%BA%A3nh+1%25", data, "Content-Type", "image/png", "x-amz-meta-city", "=?UTF-8?B?SHXhur8=?=", "x-amz-checksum-crc32", checksumOf("CRC32", data).Value)
	checkPut(t, "put", resp, body, "")
	old := map[string]string{"Content-Type": "image/png"}
	oldUser := map[string]string{"city": "Huế"}

	for _, tt := range []struct {
		name, source string
		headers      []string
		data         string
		algorithm    string
		stored, user map[string]string
	}{
		{"plain", "bkt2/a//b%20%E1%BA%A3nh+1%25", nil, data, "CRC32", old, oldUser},
		{"with a slash", "/bkt2/a%2F%2Fb%20%E1%BA%A3nh%2B1%25", nil, data, "CRC32", old, oldUser},
		{"not encoded", "bkt2/a//b ảnh+1%25", []string{"x-amz-metadata-directive", "COPY", "Content-Type", "text/plain", "x-amz-meta-a", "b"}, data, "CRC32", old, oldUser},
		{"new metadata", "bkt2/a//b%20%E1%BA%A3nh+1%25", []string{"x-amz-metadata-directive", "REPLACE", "Expires", "never", "x-amz-meta-a", "b"}, data, "CRC32",
			map[string]string{"Expires": "never"}, map[string]string{"a": "b"}},
		{"no metadata", "bkt2/a//b%20%E1%BA%A3nh+1%25", []string{"x-amz-metadata-directive", "REPLACE", "x-amz-tagging-directive", "REPLACE", "x-amz-object-annotation-directive", "EXCLUDE"}, data, "CRC32", nil, nil},
		{"other checksum", "bkt2/a//b%20%E1%BA%A3nh+1%25", []string{"x-amz-checksum-algorithm", "SHA256"}, data, "SHA256", old, oldUser},
		{"no checksum", "bkt/key", []string{"x-amz-storage-class", "STANDARD", "x-amz-acl", "bucket-owner-full-control", "x-amz-tagging-directive", "COPY", "x-amz-object-annotation-directive", "COPY"}, testData, "CRC64NVME",
			map[string]string{"Content-Type": "text/plain", "Cache-Control": "max-age=60"}, map[string]string{"owner": "alice", "city": "Huế"}},
		{"empty", "bkt/empty", nil, "", "CRC64NVME", nil, nil},
	} {
		resp, body := g.copy(t, "/bkt/copy", tt.source, tt.headers...)
		object := g.checkCopied(t, tt.name, "copy", resp, body)
		if object.ETag != md5Hex(tt.data) || *object.Checksum != *checksumOf(tt.algorithm, tt.data) || !maps.Equal(object.Headers, tt.stored) || !maps.Equal(object.UserMetadata, tt.user) {
			t.Errorf("%s: %+v, %v", tt.name, object, object.Checksum)
		}
		if _, got := g.do(t, "GET", "/bkt/copy"); got != tt.data {
			t.Errorf("%s: got %d other bytes", tt.name, len(got))
		}
	}
	resp, body = g.copy(t, "/bkt2/copy", "bkt/copy")
	checkPut(t, "the same key in another bucket", resp, body, "")
	if left := g.filesLeft(t, volume); left != 4 {
		t.Errorf("%d files are left with those of the source", left)
	}
	resp, body = g.do(t, "DELETE", "/bkt2/a//b%20%E1%BA%A3nh+1%25")
	if resp.StatusCode != http.StatusNoContent {
		t.Errorf("delete the source: %s", body)
	}
}

// The copy of an object that was uploaded in parts was not.
func TestCopyObjectOfParts(t *testing.T) {
	setForTest(t, &keepAliveInterval, time.Hour)
	for _, algorithm := range []string{"", "SHA256", "CRC32"} { // the last two are composite
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		var headers []string
		if algorithm != "" {
			headers = []string{"x-amz-checksum-algorithm", algorithm}
		}
		query := g.createUpload(t, headers...)
		data := randomData(minPartSize + 5)
		list := g.uploadParts(t, query, data, 1, 2)
		if algorithm != "" {
			parts := []string{data[:minPartSize], data[minPartSize:]}
			for i := range list {
				list[i].Checksums = []checksumElement{newChecksumElement(checksumOf(algorithm, parts[i]))}
			}
		}
		resp, body := g.complete(t, query, list)
		checkCompleted(t, algorithm, resp, body)
		source, err := g.store.GetObject(t.Context(), "bkt", "new")
		if err != nil || len(source.Parts) != 2 {
			t.Fatalf("source: %+v, %v", source, err)
		}
		want := checksumOf(cmp.Or(algorithm, defaultChecksum), data)
		for _, tt := range []struct {
			key     string
			headers []string
		}{{"copy", nil}, {"new", []string{"x-amz-metadata-directive", "REPLACE"}}} {
			resp, body = g.copy(t, "/bkt/"+tt.key, "bkt/new", tt.headers...)
			object := g.checkCopied(t, tt.key, tt.key, resp, body)
			if object.ETag != md5Hex(data) || *object.Checksum != *want {
				t.Errorf("%s %s: ETag %s, %v; want %s, %v", algorithm, tt.key, object.ETag, object.Checksum, md5Hex(data), want)
			}
			if _, got := g.do(t, "GET", "/bkt/"+tt.key); got != data {
				t.Errorf("%s %s: got %d other bytes", algorithm, tt.key, len(got))
			}
		}
		if left := g.filesLeft(t, volume); left != 2*(minPartSize/testChunkSize+1) {
			t.Errorf("%s: %d files are left", algorithm, left)
		}
	}
}

func TestCopyObjectToItself(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	data := randomData(testChunkSize + 1)
	resp, body := g.put(t, "/bkt/new", data, "Content-Type", "a/b", "x-amz-meta-a", "b", "x-amz-checksum-algorithm", "CRC32")
	checkPut(t, "put", resp, body, "")
	old, err := g.store.GetObject(t.Context(), "bkt", "new")
	if err != nil {
		t.Fatal(err)
	}
	for _, headers := range [][]string{nil, {"x-amz-metadata-directive", "COPY", "Content-Type", "text/plain"}, {"x-amz-tagging-directive", "COPY"}} {
		resp, body := g.copy(t, "/bkt/new", "bkt/n%65w", headers...)
		checkPut(t, "no change", resp, body, "InvalidRequest")
	}

	uploads := volume.uploads
	for _, tt := range []struct {
		name    string
		headers []string
		stored  map[string]string
		user    map[string]string
	}{
		{"storage class", []string{"x-amz-storage-class", "STANDARD"}, old.Headers, old.UserMetadata},
		{"tags", []string{"x-amz-tagging-directive", "REPLACE"}, old.Headers, old.UserMetadata},
		{"same checksum", []string{"x-amz-checksum-algorithm", "crc64nvme"}, old.Headers, old.UserMetadata},
		{"conditions", []string{"x-amz-metadata-directive", "REPLACE", "x-amz-meta-c", "d", "If-Match", old.ETag, "x-amz-copy-source-if-match", old.ETag}, nil, map[string]string{"c": "d"}},
	} {
		resp, body := g.copy(t, "/bkt/new", "bkt/new", tt.headers...)
		object := g.checkCopied(t, tt.name, "new", resp, body)
		if !maps.Equal(object.Headers, tt.stored) || !maps.Equal(object.UserMetadata, tt.user) || object.Size != old.Size || object.ETag != old.ETag || *object.Checksum != *old.Checksum || !reflect.DeepEqual(object.Chunks, old.Chunks) || !object.LastModified.After(old.LastModified) {
			t.Errorf("%s: %+v; was %+v", tt.name, object, old)
		}
	}
	if left := g.filesLeft(t, volume); volume.uploads != uploads || left != 2 {
		t.Errorf("%d uploads, %d files are left", volume.uploads-uploads, left)
	}

	// These need the data.
	for key, algorithm := range map[string]string{"new": "SHA1", "key": defaultChecksum} {
		resp, body := g.copy(t, "/bkt/"+key, "bkt/"+key, "x-amz-checksum-algorithm", algorithm)
		if object := g.checkCopied(t, key, key, resp, body); object.Checksum.Algorithm != algorithm {
			t.Errorf("%s: %v", key, object.Checksum)
		}
	}
	if left := g.filesLeft(t, volume); left != 3 {
		t.Errorf("%d files are left", left)
	}
	if _, got := g.do(t, "GET", "/bkt/new"); got != data {
		t.Errorf("got %d other bytes", len(got))
	}
}

// If the object changes before its metadata, its data is garbage already, and the
// new metadata must not refer to it.
func TestCopyObjectToItselfWhileReplaced(t *testing.T) {
	for _, tt := range []struct {
		name    string
		replace func(store MetadataStore, source *ObjectMetadata) error
		headers []string
		code    string
	}{
		{"replaced", func(store MetadataStore, _ *ObjectMetadata) error {
			return store.PutObject(context.Background(), "bkt", "new", &ObjectMetadata{ETag: "x"}, nil)
		}, nil, ""},
		{"deleted", func(store MetadataStore, _ *ObjectMetadata) error {
			return store.DeleteObject(context.Background(), "bkt", "new", nil)
		}, nil, ""},
		{"new metadata", func(store MetadataStore, source *ObjectMetadata) error {
			other := *source
			other.Headers = map[string]string{"Expires": "now"}
			return store.PutObject(context.Background(), "bkt", "new", &other, nil)
		}, nil, ""},
		{"with a condition", func(store MetadataStore, _ *ObjectMetadata) error {
			return store.PutObject(context.Background(), "bkt", "new", &ObjectMetadata{ETag: "x"}, nil)
		}, []string{"If-Match", md5Hex("data")}, "PreconditionFailed"},
	} {
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		resp, body := g.put(t, "/bkt/new", "data")
		checkPut(t, "put", resp, body, "")
		source, err := g.store.GetObject(t.Context(), "bkt", "new")
		if err != nil {
			t.Fatal(err)
		}
		writes := 0
		g.replaceStore(t, func(put func() error) error {
			if writes++; writes == 1 {
				if err := tt.replace(g.store, source); err != nil {
					return err
				}
			}
			return put()
		})
		resp, body = g.copy(t, "/bkt/new", "bkt/new", append([]string{"x-amz-metadata-directive", "REPLACE", "Content-Type", "a/b"}, tt.headers...)...)
		checkPut(t, tt.name, resp, body, tt.code)
		left, want := g.filesLeft(t, volume), 1
		if tt.code != "" {
			want = 0
		} else if resp, got := g.do(t, "GET", "/bkt/new"); got != "data" || resp.Header.Get("Content-Type") != "a/b" {
			t.Errorf("%s: %q, %v", tt.name, got, resp.Header)
		}
		if left != want {
			t.Errorf("%s: %d files are left, want %d", tt.name, left, want)
		}
	}
}

// racingStore replaces an object after it was read for the first time.
type racingStore struct {
	MetadataStore
	replace func() error
}

func (s *racingStore) GetObject(ctx context.Context, bucket, key string) (*ObjectMetadata, error) {
	object, err := s.MetadataStore.GetObject(ctx, bucket, key)
	if replace := s.replace; replace != nil {
		s.replace = nil
		err = errors.Join(err, replace())
	}
	return object, err
}

// The object that passes the condition is not the one that is copied.
func TestCopyObjectToItselfAfterReplaced(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	resp, body := g.put(t, "/bkt/new", "data")
	checkPut(t, "put", resp, body, "")
	other, err := g.store.GetObject(t.Context(), "bkt", "new")
	if err != nil {
		t.Fatal(err)
	}
	g.s3a.metadata = &racingStore{g.store, func() error { return g.store.PutObject(context.Background(), "bkt", "key", other, nil) }}
	resp, body = g.copy(t, "/bkt/key", "bkt/key", "x-amz-metadata-directive", "REPLACE", "If-Match", testETag)
	checkPut(t, "copy", resp, body, "PreconditionFailed")
}

// lostChunks returns chunks of an object with this size that are not stored.
func lostChunks(size int64) []Chunk {
	var chunks []Chunk
	for ; size > 0; size -= defaultChunkSize {
		chunks = append(chunks, Chunk{"7,x", min(size, defaultChunkSize)})
	}
	return chunks
}

func TestCopyObjectRefused(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	large := &ObjectMetadata{Size: maxPutSize + 1, ETag: "x-2", LastModified: testModified, Parts: []ObjectPart{{Number: 1, Size: maxPutSize}, {Number: 2, Size: 1}}}
	if err := g.store.PutObject(t.Context(), "bkt", "large", large, nil); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		source, code string
		headers      []string
	}{
		{"", "InvalidArgument", nil},
		{"/", "InvalidArgument", nil},
		{"bkt", "InvalidArgument", nil},
		{"bkt/", "InvalidArgument", nil},
		{"//key", "InvalidArgument", nil},
		{"bkt/key%zz", "InvalidArgument", nil},
		{"bkt/key?", "InvalidArgument", nil},
		{"bkt/key?acl", "InvalidArgument", nil},
		{"bkt/key?versionId=null", "NotImplemented", nil},
		{"Bkt/key", "InvalidBucketName", nil},
		{"arn:aws:s3:us-west-2:123456789012:accesspoint/ap/object/key", "InvalidBucketName", nil},
		{"bkt/../key", "InvalidURI", nil},
		{"bkt/%FF", "InvalidURI", nil},
		{"bkt/" + strings.Repeat("k", 1025), "KeyTooLongError", nil},
		{"bkt/missing", "NoSuchKey", nil},
		{"bkt/key%3Facl", "NoSuchKey", nil},
		{"missing/key", "NoSuchBucket", nil},
		{"bkt/large", "InvalidRequest", nil},
		{"bkt/key", "InvalidArgument", []string{"x-amz-metadata-directive", "replace"}},
		{"bkt/key", "InvalidArgument", []string{"x-amz-tagging-directive", "x"}},
		{"bkt/key", "InvalidArgument", []string{"x-amz-object-annotation-directive", "REPLACE"}},
		{"bkt/key", "InvalidArgument", []string{"Range", "bytes=0-1"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-copy-source-range", "bytes=0-1"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-tagging", "a=b"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-copy-source-server-side-encryption-customer-algorithm", "AES256"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-source-expected-bucket-owner", "1"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-website-redirect-location", "/"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-checksum-crc32", "AAAAAA=="}},
		{"bkt/key", "InvalidRequest", []string{"x-amz-checksum-algorithm", "CRC"}},
		{"bkt/key", "NotImplemented", []string{"x-amz-checksum-algorithm", "XXHASH3"}},
		{"bkt/key", "InvalidStorageClass", []string{"x-amz-storage-class", "GLACIER"}},
		{"bkt/key", "AccessControlListNotSupported", []string{"x-amz-acl", "public-read"}},
		{"bkt/key", "MetadataTooLarge", []string{"x-amz-metadata-directive", "REPLACE", "x-amz-meta-a", strings.Repeat("a", 2048)}},
		{"bkt/key", "PreconditionFailed", []string{"If-None-Match", "*"}},
		{"bkt/key", "PreconditionFailed", []string{"If-Match", `"x"`}},
		{"bkt/key", "NotImplemented", []string{"If-None-Match", `"x"`}},
		{"bkt/key", "PreconditionFailed", []string{"x-amz-copy-source-if-match", `"x"`}},
	} {
		resp, body := g.copy(t, "/bkt/empty", tt.source, tt.headers...)
		checkPut(t, tt.source+" "+strings.Join(tt.headers, " "), resp, body, tt.code)
	}
	large.Size--
	large.Chunks = lostChunks(large.Size)
	if err := g.store.PutObject(t.Context(), "bkt", "large", large, nil); err != nil {
		t.Fatal(err)
	}
	resp, body := g.copy(t, "/bkt/empty", "bkt/large")
	checkPut(t, "5 GB without the data", resp, body, "InternalError")
	resp, body = g.copy(t, "/missing/copy", "bkt/key")
	checkPut(t, "missing bucket", resp, body, "NoSuchBucket")
	resp, body = g.copy(t, "/bkt/copy?partNumber=1", "bkt/key")
	checkPut(t, "unknown query", resp, body, "NotImplemented")
	if object, err := g.store.GetObject(t.Context(), "bkt", "empty"); err != nil || !object.LastModified.Equal(testModified) || volume.uploads != 0 {
		t.Errorf("the object is %+v, %v; %d uploads", object, err, volume.uploads)
	}
}

// The combinations are those that the AWS documentation mentions.
func TestCopySourceConditions(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	const at, before, after = "Fri, 02 Jan 2026 03:04:05 GMT", "Thu, 01 Jan 2026 00:00:00 GMT", "Sat, 03 Jan 2026 00:00:00 GMT"
	for _, tt := range []struct {
		headers []string
		copied  bool
	}{
		{[]string{"if-match", `"` + testETag + `"`}, true},
		{[]string{"if-match", testETag}, true},
		{[]string{"if-match", `"x"`}, false},
		{[]string{"if-none-match", `"x"`}, true},
		{[]string{"if-none-match", testETag}, false},
		{[]string{"if-modified-since", before}, true},
		{[]string{"if-modified-since", at}, false},
		{[]string{"if-unmodified-since", at}, true},
		{[]string{"if-unmodified-since", before}, false},
		{[]string{"if-match", testETag, "if-unmodified-since", before}, true},
		{[]string{"if-match", `"x"`, "if-unmodified-since", after}, false},
		{[]string{"if-none-match", testETag, "if-modified-since", before}, false},
		{[]string{"if-none-match", `"x"`, "if-modified-since", after}, true},
	} {
		headers := slices.Clone(tt.headers)
		for i := 0; i < len(headers); i += 2 {
			headers[i] = "x-amz-copy-source-" + headers[i]
		}
		resp, body := g.copy(t, "/bkt/copy", "bkt/key", headers...)
		code := "PreconditionFailed"
		if tt.copied {
			code = ""
		}
		checkPut(t, strings.Join(tt.headers, " "), resp, body, code)
	}
}

// Damaged data must not get checksums that match it.
func TestCopyObjectDamaged(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	resp, body := g.put(t, "/bkt/new", "data")
	checkPut(t, "put", resp, body, "")
	object, err := g.store.GetObject(t.Context(), "bkt", "new")
	if err != nil {
		t.Fatal(err)
	}
	parts := *object // the ETag is not that of the data
	parts.Parts = []ObjectPart{{Number: 1, Size: 4, Checksum: object.Checksum.Value}}
	parts.ETag = "x-1"
	if err := g.store.PutObject(t.Context(), "bkt", "parts", &parts, nil); err != nil {
		t.Fatal(err)
	}
	volume.mu.Lock()
	volume.files[object.Chunks[0].FileID] = "dada"
	volume.mu.Unlock()
	old := *object
	old.Checksum = nil // as from other programs
	if err := g.store.PutObject(t.Context(), "bkt", "old", &old, nil); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"new", "parts", "old"} {
		resp, body = g.copy(t, "/bkt/copy", "bkt/"+key)
		checkPut(t, key, resp, body, "InternalError")
	}
	if left := g.filesLeft(t, volume); left != 1 {
		t.Errorf("%d files are left", left)
	}
}

func TestCopyObjectSlowly(t *testing.T) {
	setForTest(t, &keepAliveInterval, 5*time.Millisecond)
	for _, tt := range []struct {
		name string
		put  func(put func() error) error
		code string
	}{
		{"copied", func(put func() error) error { return put() }, ""},
		{"refused", func(func() error) error { return errPreconditionFailed }, "PreconditionFailed"},
		{"failed", func(func() error) error { return errors.New("disk on fire") }, "InternalError"},
	} {
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		volume.delay = 60 * time.Millisecond
		g.replaceStore(t, tt.put)
		resp, body := g.copy(t, "/bkt/copy", "bkt/key")
		begin := xml.Header + strings.Repeat(keepAliveData, 2)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/xml" || !strings.HasPrefix(body, begin) || strings.Count(body, "<?xml") != 1 {
			t.Errorf("%s: status %d, %v, %q", tt.name, resp.StatusCode, resp.Header, body)
		}
		if tt.code == "" {
			g.checkCopied(t, tt.name, "copy", resp, body)
			continue
		}
		checkPut(t, tt.name, resp, body, tt.code)
		if id := resp.Header.Get("x-amz-request-id"); !strings.Contains(body, "<RequestId>"+id+"</RequestId>") {
			t.Errorf("%s: the ID is not %s in %s", tt.name, id, body)
		}
	}
}

func TestCopyObjectPanic(t *testing.T) {
	setForTest(t, &keepAliveInterval, 5*time.Millisecond)
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	g.replaceStore(t, func(func() error) error { panic("bug") })
	resp, body := g.copy(t, "/bkt/copy", "bkt/empty")
	checkPut(t, "at once", resp, body, "InternalError")

	g.replaceStore(t, func(func() error) error {
		time.Sleep(50 * time.Millisecond)
		panic("bug")
	})
	req, err := http.NewRequest("PUT", g.URL+"/bkt/copy", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-amz-copy-source", "bkt/empty")
	resp, err = http.DefaultTransport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if data, err := io.ReadAll(resp.Body); err == nil {
		t.Errorf("late: the answer is complete: %q", data)
	}
}

func TestCopyObjectSDK(t *testing.T) {
	setForTest(t, &keepAliveInterval, 5*time.Millisecond)
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	client := g.signedClient(t)
	in := &s3.CopyObjectInput{Bucket: aws.String("bkt"), Key: aws.String("sdk"), CopySource: aws.String("bkt/key")}
	for _, delay := range []time.Duration{0, 50 * time.Millisecond} {
		volume.delay = delay
		out, err := client.CopyObject(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		if result := out.CopyObjectResult; aws.ToString(result.ETag) != `"`+testETag+`"` || aws.ToString(result.ChecksumCRC64NVME) != checksumOf(defaultChecksum, testData).Value || result.ChecksumType != types.ChecksumTypeFullObject || time.Since(aws.ToTime(result.LastModified)) > time.Minute {
			t.Errorf("CopyObject after %v: %+v", delay, result)
		}
	}
	in.Key, in.CopySourceIfNoneMatch = aws.String("other"), aws.String(testETag)
	var failed smithy.APIError
	if _, err := client.CopyObject(t.Context(), in); !errors.As(err, &failed) || failed.ErrorCode() != "PreconditionFailed" {
		t.Errorf("CopyObject with a condition that fails: %v", err)
	}
	in.CopySourceIfNoneMatch = nil

	// An error in an answer with status 200.
	g.replaceStore(t, func(func() error) error { return errPreconditionFailed })
	if _, err := client.CopyObject(t.Context(), in); !errors.As(err, &failed) || failed.ErrorCode() != "PreconditionFailed" {
		t.Errorf("CopyObject that fails late: %v", err)
	}
}

func TestUploadPartCopy(t *testing.T) {
	data := randomData(minPartSize + 2*testChunkSize + 9)
	for _, algorithm := range []string{"", "CRC32", "SHA256"} {
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		resp, body := g.put(t, "/bkt/large", data)
		checkPut(t, "put", resp, body, "")
		var headers []string
		if algorithm != "" {
			headers = []string{"x-amz-checksum-algorithm", algorithm}
		}
		query := g.createUpload(t, headers...)
		want := ""
		var list []completedPart
		for i, tt := range []struct{ source, byteRange, data string }{
			{"bkt/large", "bytes=" + strconv.Itoa(testChunkSize+1) + "-" + strconv.Itoa(testChunkSize+minPartSize), data[testChunkSize+1 : testChunkSize+minPartSize+1]},
			{"/bkt/large", "", data},
			{"bkt/large", "bytes=0-" + strconv.Itoa(len(data)-1), data},
			{"bkt/key", "", testData},
		} {
			// The first one is replaced.
			for range 2 {
				resp, body = g.copy(t, "/bkt/new?"+query+"&partNumber="+strconv.Itoa(i+1), tt.source, "x-amz-copy-source-range", tt.byteRange)
			}
			checkPut(t, tt.byteRange, resp, body, "")
			part := g.upload(query).parts[i+1]
			sum := checksumOf(cmp.Or(algorithm, defaultChecksum), tt.data)
			if part.Number != i+1 || part.ETag != md5Hex(tt.data) || *part.Checksum != *sum || part.Size != int64(len(tt.data)) {
				t.Errorf("%s %s: %+v, %v", algorithm, tt.byteRange, part, part.Checksum)
			}
			result := `<CopyPartResult xmlns="` + xmlNamespace + `"><LastModified>` + formatTime(part.LastModified) + "</LastModified><ETag>&#34;" + part.ETag + "&#34;</ETag>"
			if algorithm != "" {
				result += "<Checksum" + algorithm + ">" + sum.Value + "</Checksum" + algorithm + ">"
			}
			if body != xml.Header+result+"</CopyPartResult>" {
				t.Errorf("%s %s: %s", algorithm, tt.byteRange, body)
			}
			list = append(list, completedPart{i + 1, part.ETag, []checksumElement{newChecksumElement(part.Checksum)}})
			want += tt.data
		}
		resp, body = g.complete(t, query, list)
		checkCompleted(t, algorithm, resp, body)
		if _, got := g.do(t, "GET", "/bkt/new"); got != want {
			t.Errorf("%s: got %d other bytes", algorithm, len(got))
		}
		if resp, body = g.do(t, "DELETE", "/bkt/new"); resp.StatusCode != http.StatusNoContent {
			t.Errorf("delete: %s", body)
		}
		if left := g.filesLeft(t, volume); left != len(data)/testChunkSize+1 {
			t.Errorf("%s: %d files are left with those of the source", algorithm, left)
		}
	}
}

func TestUploadPartCopyRefused(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	size := int64(maxPutSize + 2)
	for key, size := range map[string]int64{"large": size, "small": minPartSize} {
		if err := g.store.PutObject(t.Context(), "bkt", key, &ObjectMetadata{Size: size, ETag: "x", LastModified: testModified, Chunks: lostChunks(size)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	query := g.createUpload(t)
	for _, tt := range []struct {
		query, source, code string
		headers             []string
	}{
		{"", "", "InvalidArgument", nil},
		{"", "bkt/missing", "NoSuchKey", nil},
		{"", "missing/key", "NoSuchBucket", nil},
		{"", "bkt/key?versionId=1", "NotImplemented", nil},
		{"&partNumber=0", "bkt/key", "InvalidArgument", nil},
		{"&partNumber=10001", "bkt/key", "InvalidArgument", nil},
		{"", "bkt/key", "PreconditionFailed", []string{"x-amz-copy-source-if-none-match", testETag}},
		{"", "bkt/large", "InvalidRequest", nil},
		{"", "bkt/large", "InvalidRequest", []string{"x-amz-copy-source-range", "bytes=1-5368709121"}},
		{"", "bkt/large", "InternalError", []string{"x-amz-copy-source-range", "bytes=1-5368709120"}}, // there is no data
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=1-5368709122"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=5368709122-5368709122"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=0-99999999999999999999"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=2-1"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=1-"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=-1"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "0-1"}},
		{"", "bkt/large", "InvalidArgument", []string{"x-amz-copy-source-range", "bytes=0-1,3-4"}},
		{"", "bkt/large", "InvalidArgument", []string{"Range", "bytes=0-1"}},
		{"", "bkt/small", "InvalidRequest", []string{"x-amz-copy-source-range", "bytes=0-1"}},
		{"", "bkt/key", "NotImplemented", []string{"x-amz-metadata-directive", "COPY"}},
		{"", "bkt/key", "NotImplemented", []string{"x-amz-checksum-crc32", "AAAAAA=="}},
	} {
		uri := "/bkt/new?" + query + cmp.Or(tt.query, "&partNumber=1")
		resp, body := g.copy(t, uri, tt.source, tt.headers...)
		checkPut(t, tt.query+" "+tt.source+" "+strings.Join(tt.headers, " "), resp, body, tt.code)
	}
	resp, body := g.copy(t, "/bkt/new?partNumber=1&uploadId=1", "bkt/key")
	checkPut(t, "missing upload", resp, body, "NoSuchUpload")
	if n := len(g.upload(query).parts); n != 0 || volume.uploads != 0 {
		t.Errorf("%d parts, %d uploads", n, volume.uploads)
	}
}

// A part can be checked too if the source was uploaded in the same parts.
func TestUploadPartCopyDamaged(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	query := g.createUpload(t)
	data := randomData(minPartSize + 5)
	resp, body := g.complete(t, query, g.uploadParts(t, query, data, 1, 2))
	checkCompleted(t, "complete", resp, body)
	source, err := g.store.GetObject(t.Context(), "bkt", "new")
	if err != nil {
		t.Fatal(err)
	}
	volume.mu.Lock()
	volume.files[source.Chunks[len(source.Chunks)-1].FileID] = "dada!"
	volume.mu.Unlock()
	query = g.createUpload(t)
	for _, tt := range []struct{ byteRange, code string }{
		{"bytes=0-5242879", ""},
		{"bytes=5242880-5242884", "InternalError"},
		{"", "InternalError"},
		{"bytes=5242880-5242883", ""}, // nobody can tell
	} {
		resp, body := g.copy(t, "/bkt/new?"+query+"&partNumber=1", "bkt/new", "x-amz-copy-source-range", tt.byteRange)
		checkPut(t, tt.byteRange, resp, body, tt.code)
	}
	if left := g.filesLeft(t, volume); left != len(source.Chunks)+1 {
		t.Errorf("%d files are left", left)
	}
}

func TestUploadPartCopyLate(t *testing.T) {
	setForTest(t, &keepAliveInterval, 5*time.Millisecond)
	g := newTestGateway(t)
	query := ""
	volume := g.seaweed.addVolume(t, "7", func(int) int {
		g.send(t, "DELETE", "/bkt/new?"+query, "") // while the data is on its way
		return 0
	})
	volume.delay = 60 * time.Millisecond
	query = g.createUpload(t)
	resp, body := g.copy(t, "/bkt/new?"+query+"&partNumber=1", "bkt/key")
	checkPut(t, "aborted", resp, body, "NoSuchUpload")
	if left := g.filesLeft(t, volume); left != 0 || resp.StatusCode != http.StatusOK {
		t.Errorf("status %d, %d files are left", resp.StatusCode, left)
	}
}

func TestGetObjectTagging(t *testing.T) {
	g := newTestGateway(t)
	resp, body := g.do(t, "GET", "/bkt/key?tagging")
	if resp.StatusCode != http.StatusOK || body != xml.Header+`<Tagging xmlns="`+xmlNamespace+`"><TagSet></TagSet></Tagging>` {
		t.Errorf("status %d, %s", resp.StatusCode, body)
	}
	for uri, code := range map[string]string{"/bkt/missing?tagging": "NoSuchKey", "/missing/key?tagging": "NoSuchBucket"} {
		resp, body := g.do(t, "GET", uri)
		checkPut(t, uri, resp, body, code)
	}
	resp, body = g.do(t, "GET", "/bkt/key?tagging", "x-amz-expected-bucket-owner", "1")
	checkPut(t, "owner", resp, body, "NotImplemented")
}

func TestUploadPartCopySDK(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.addVolume(t, "7", nil)
	client := g.signedClient(t)
	data := randomData(2 * minPartSize)
	bucket, key := aws.String("bkt"), aws.String("sdk")
	if _, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: bucket, Key: aws.String("ả+ b"), Body: strings.NewReader(data)}); err != nil {
		t.Fatal(err)
	}
	upload, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: bucket, Key: key, ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
	if err != nil {
		t.Fatal(err)
	}
	var parts []types.CompletedPart
	for i, byteRange := range []string{"bytes=0-5242879", "bytes=5242880-10485759"} {
		number := aws.Int32(int32(i + 1))
		out, err := client.UploadPartCopy(t.Context(), &s3.UploadPartCopyInput{Bucket: bucket, Key: key, UploadId: upload.UploadId, PartNumber: number, CopySource: aws.String("bkt/%E1%BA%A3%2B%20b"), CopySourceRange: aws.String(byteRange)})
		if err != nil {
			t.Fatal(err)
		}
		if out.CopyPartResult.LastModified == nil {
			t.Errorf("part %d has no time", i+1)
		}
		parts = append(parts, types.CompletedPart{PartNumber: number, ETag: out.CopyPartResult.ETag, ChecksumSHA256: out.CopyPartResult.ChecksumSHA256})
	}
	if _, err := client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{Bucket: bucket, Key: key, UploadId: upload.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	out, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: bucket, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(out.Body); err != nil || string(got) != data {
		t.Errorf("got %d other bytes, %v", len(got), err)
	}
	tags, err := client.GetObjectTagging(t.Context(), &s3.GetObjectTaggingInput{Bucket: bucket, Key: key})
	if err != nil || len(tags.TagSet) != 0 {
		t.Errorf("GetObjectTagging: %+v, %v", tags, err)
	}
}
