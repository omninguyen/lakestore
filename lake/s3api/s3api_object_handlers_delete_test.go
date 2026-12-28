package s3api

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

func TestDeleteObject(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	keys := []string{"a/b", "a//b", "a/b/", "a%0Ab"}
	for _, key := range keys {
		g.put(t, "/bkt/"+key, "data")
	}
	for i, key := range append(keys, "a/b", "never") { // it is no error if there is none
		resp, body := g.send(t, "DELETE", "/bkt/"+key+"?x-id=DeleteObject", "")
		if resp.StatusCode != http.StatusNoContent || body != "" {
			t.Errorf("DELETE %s: status %d, %s", key, resp.StatusCode, body)
		}
		if resp, _ := g.do(t, "HEAD", "/bkt/"+key); resp.StatusCode != http.StatusNotFound {
			t.Errorf("HEAD %s after it was deleted: status %d", key, resp.StatusCode)
		}
		want := max(0, len(keys)-1-i)
		if left := g.filesLeft(t, volume); left != want {
			t.Errorf("%d files are left after %s was deleted, want %d", left, key, want)
		}
	}
	resp, body := g.send(t, "DELETE", "/other/key", "")
	checkPut(t, "missing bucket", resp, body, "NoSuchBucket")
	if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
		t.Errorf("another object is now %q", body)
	}
}

func TestDeleteObjectConditions(t *testing.T) {
	g := newTestGateway(t)
	other := `"` + md5Hex("x") + `"`
	for _, tt := range []struct {
		name, key, header, value, code string
	}{
		{"other ETag", "key", "If-Match", other, "PreconditionFailed"},
		{"any ETag of a missing object", "new", "If-Match", "*", "NoSuchKey"},
		{"ETag of a missing object", "new", "If-Match", other, "NoSuchKey"},
		{"none match", "key", "If-None-Match", "*", "NotImplemented"},
		{"modified since", "key", "If-Unmodified-Since", "Thu, 01 Dec 2030 16:00:00 GMT", "NotImplemented"},
		{"size", "key", "x-amz-if-match-size", "1", "NotImplemented"},
		{"time", "key", "x-amz-if-match-last-modified-time", "Thu, 01 Dec 2030 16:00:00 GMT", "NotImplemented"},
		{"owner", "key", "x-amz-expected-bucket-owner", "1", "NotImplemented"},
		{"MFA", "key", "x-amz-mfa", "1 2", "NotImplemented"},
	} {
		resp, body := g.send(t, "DELETE", "/bkt/"+tt.key, "", tt.header, tt.value)
		checkPut(t, tt.name, resp, body, tt.code)
	}
	if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
		t.Errorf("the object is now %q", body)
	}
	for key, headers := range map[string][]string{
		"key":   {"If-Match", other + `, "` + testETag + `"`, "x-amz-bypass-governance-retention", "true"},
		"empty": {"If-Match", "*"},
	} {
		if resp, body := g.send(t, "DELETE", "/bkt/"+key, "", headers...); resp.StatusCode != http.StatusNoContent {
			t.Errorf("DELETE %s: status %d, %s", key, resp.StatusCode, body)
		}
	}
}

// Once the object is gone, repeating the completion of its upload must not say
// that it is there.
func TestCompleteAfterDelete(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	query := g.createUpload(t)
	list := g.uploadParts(t, query, "data", 1)
	resp, body := g.complete(t, query, list)
	checkCompleted(t, "complete", resp, body)
	g.send(t, "DELETE", "/bkt/new", "")
	resp, body = g.complete(t, query, list)
	checkPut(t, "again", resp, body, "NoSuchUpload")
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
}

// signedClient returns an SDK client for the gateway with authentication on.
func (g *testGateway) signedClient(t *testing.T) *s3.Client {
	s3a := &S3ApiServer{log: newTestLog(t), iam: testIAM(t), metadata: g.store, volumes: newTestVolumeClient(g.seaweed.master)}
	g.Config.Handler = s3a.newRouter()
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(g.URL),
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
		UsePathStyle: true,
	})
}

func TestDeleteObjectSDK(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	client := g.signedClient(t)
	bucket, key := aws.String("bkt"), aws.String("a//b ảnh+1")
	put, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader("data")})
	if err != nil {
		t.Fatal(err)
	}
	var failed smithy.APIError
	_, err = client.DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: bucket, Key: key, IfMatch: aws.String(`"x"`)})
	if !errors.As(err, &failed) || failed.ErrorCode() != "PreconditionFailed" {
		t.Errorf("DeleteObject with another ETag: %v", err)
	}
	if _, err := client.DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: bucket, Key: key, IfMatch: put.ETag}); err != nil {
		t.Errorf("DeleteObject: %v", err)
	}
	if left := g.filesLeft(t, volume); left != 0 {
		t.Errorf("%d files are left", left)
	}
}

// deleteObjects sends a DeleteObjects request with this body and its MD5.
func (g *testGateway) deleteObjects(t *testing.T, uri, body string, headers ...string) (*http.Response, string) {
	t.Helper()
	sum := md5.Sum([]byte(body))
	return g.send(t, "POST", uri, body, append(headers, "Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))...)
}

func TestDeleteObjects(t *testing.T) {
	const start, end = xml.Header + `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`, `</DeleteResult>`
	deleted := func(key string) string { return "<Deleted><Key>" + key + "</Key></Deleted>" }
	failed := func(key string, err *s3Error) string {
		return "<Error><Key>" + key + "</Key><Code>" + err.Code + "</Code><Message>" + err.Message + "</Message></Error>"
	}
	long := strings.Repeat("k", maxKeyLength+1)
	for _, tt := range []struct{ name, uri, body, want, left string }{
		{"some", "/bkt?delete", `<Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Object><Key>a//b</Key></Object><Object><Key>missing</Key></Object><Object><Key>a&lt;&#13;&#10;b</Key></Object></Delete>`,
			deleted("a//b") + deleted("missing") + deleted("a&lt;&#xD;&#xA;b"), "a/b, c "},
		{"slash", "/bkt/?delete=&x-id=DeleteObjects", "<Delete><Quiet>false</Quiet><Object><Key>c </Key><VersionId></VersionId></Object></Delete>", deleted("c "), "a//b, a/b, a<\r\nb"},
		{"quiet", "/bkt?delete", "<Delete><Object><Key>a/b</Key></Object><Object><Key>" + long + "</Key></Object><Quiet>true</Quiet></Delete>", failed(long, errKeyTooLong), "a//b, a<\r\nb, c "},
		{"quiet without errors", "/bkt?delete", "<Delete><Quiet>true</Quiet><Object><Key>a/b</Key></Object></Delete>", "", "a//b, a<\r\nb, c "},
		{"twice", "/bkt?delete", "<Delete><Object><Key>a/b</Key></Object><Object><Key>a/b</Key></Object></Delete>", deleted("a/b") + deleted("a/b"), "a//b, a<\r\nb, c "},
		{"conditions", "/bkt?delete", `<Delete><Object><Key>a/b</Key><ETag>"` + md5Hex("a/b") + `"</ETag></Object><Object><Key>a//b</Key><ETag>` + md5Hex("a//b") + `</ETag></Object><Object><Key>c </Key><ETag>x</ETag></Object><Object><Key>missing</Key><ETag>*</ETag></Object></Delete>`,
			deleted("a/b") + deleted("a//b") + failed("c ", errPreconditionFailed) + failed("missing", ErrNoSuchKey), "a<\r\nb, c "},
		{"refused", "/bkt?delete", "<Delete><Object><Key>../x</Key></Object><Object><Key>c </Key><ETag></ETag></Object><Object><Key>a/b</Key><VersionId>v</VersionId></Object><Object><Key>a/b</Key><Size>3</Size></Object><Object><Key>a/b</Key><LastModifiedTime>x</LastModifiedTime></Object></Delete>",
			failed("../x", &s3Error{Code: errInvalidURI.Code, Message: "Couldn&#39;t parse the specified URI."}) + failed("c ", errPreconditionFailed) + strings.Repeat(failed("a/b", errNotImplemented), 3), "a//b, a/b, a<\r\nb, c "},
	} {
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		for _, key := range []string{"a/b", "a//b", "a<\r\nb", "c "} {
			g.put(t, "/bkt/"+url.PathEscape(key), key)
		}
		resp, body := g.deleteObjects(t, tt.uri, tt.body)
		if resp.StatusCode != http.StatusOK || body != start+tt.want+end {
			t.Errorf("%s: status %d, %s\nwant %s", tt.name, resp.StatusCode, body, tt.want)
		}
		keys := slices.DeleteFunc(slices.Sorted(maps.Keys(g.store.buckets["bkt"])), func(key string) bool { return key == "key" || key == "empty" })
		if got := strings.Join(keys, ", "); got != tt.left {
			t.Errorf("%s: %q are left, want %q", tt.name, got, tt.left)
		}
		if left := g.filesLeft(t, volume); left != len(keys) {
			t.Errorf("%s: %d files are left of %d objects", tt.name, left, len(keys))
		}
	}
}

func TestDeleteObjectsRefused(t *testing.T) {
	g := newTestGateway(t)
	object := "<Object><Key>key</Key></Object>"
	valid := "<Delete>" + object + "</Delete>"
	for _, tt := range []struct {
		name, uri, body string
		headers         []string
		code            string
	}{
		{"missing bucket", "/other?delete", valid, nil, "NoSuchBucket"},
		{"too many", "/bkt?delete", "<Delete>" + strings.Repeat(object, maxDeletedObjects+1) + "</Delete>", nil, "MalformedXML"},
		{"no object", "/bkt?delete", "<Delete></Delete>", nil, "MalformedXML"},
		{"no key", "/bkt?delete", "<Delete>" + object + "<Object></Object></Delete>", nil, "MalformedXML"},
		{"empty", "/bkt?delete", "", nil, "MissingRequestBodyError"},
		{"cut short", "/bkt?delete", "<Delete>" + object, nil, "MalformedXML"},
		{"other document", "/bkt?delete", "<Remove>" + object + "</Remove>", nil, "MalformedXML"},
		{"quiet is no boolean", "/bkt?delete", "<Delete>" + object + "<Quiet>x</Quiet></Delete>", nil, "MalformedXML"},
		{"too large", "/bkt?delete", valid + strings.Repeat(" ", maxDeletionSize), nil, "MalformedXML"},
		{"wrong checksum", "/bkt?delete", valid, []string{"x-amz-checksum-crc32", "AAAAAA=="}, "BadDigest"},
		{"wrong SHA-256", "/bkt?delete", valid, []string{"x-amz-content-sha256", strings.Repeat("0", 64)}, "XAmzContentSHA256Mismatch"},
		{"condition", "/bkt?delete", valid, []string{"If-Match", "*"}, "NotImplemented"},
		{"other condition", "/bkt?delete", valid, []string{"If-None-Match", "*"}, "NotImplemented"},
		{"owner", "/bkt?delete", valid, []string{"x-amz-expected-bucket-owner", "1"}, "NotImplemented"},
		{"other operation", "/bkt?delete&versionId=v", valid, nil, "NotImplemented"},
	} {
		resp, body := g.deleteObjects(t, tt.uri, tt.body, tt.headers...)
		checkPut(t, tt.name, resp, body, tt.code)
	}
	for _, tt := range []struct{ name, header, value, code string }{
		{"no checksum", "x-amz-meta-a", "b", "InvalidRequest"},
		{"wrong MD5", "Content-MD5", "1B2M2Y8AsgTpgAmY7PhCfg==", "BadDigest"},
		{"invalid MD5", "Content-MD5", "x", "InvalidDigest"},
		{"invalid checksum", "x-amz-checksum-sha1", "x", "InvalidRequest"},
		{"checksum in a trailer", "x-amz-trailer", "x-amz-checksum-crc32", "InvalidRequest"},
	} {
		resp, body := g.send(t, "POST", "/bkt?delete", valid, tt.header, tt.value)
		checkPut(t, tt.name, resp, body, tt.code)
	}
	if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
		t.Errorf("the object is now %q", body)
	}
}

// deleteHook changes what happens when an object is deleted.
type deleteHook struct {
	MetadataStore
	before func(key string) error
}

func (s deleteHook) DeleteObject(ctx context.Context, bucket, key string, check func(*ObjectMetadata) error) error {
	if err := s.before(key); err != nil {
		return err
	}
	return s.MetadataStore.DeleteObject(ctx, bucket, key, check)
}

// The largest request must fit, and one failure must not keep the others from
// being deleted, nor tell the client what is wrong with the database.
func TestDeleteManyObjects(t *testing.T) {
	g := newTestGateway(t)
	var body strings.Builder
	body.WriteString("<Delete>")
	for i := range maxDeletedObjects {
		key := fmt.Sprintf("%04d", i) + strings.Repeat(`"`, maxKeyLength-4)
		if err := g.store.PutObject(t.Context(), "bkt", key, &ObjectMetadata{}, nil); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&body, "<Object><Key>%s</Key><ETag>*</ETag></Object>", strings.ReplaceAll(key, `"`, "&quot;"))
	}
	body.WriteString("</Delete>")
	var parallel, most atomic.Int32
	g.s3a.metadata = deleteHook{g.store, func(key string) error {
		n := parallel.Add(1)
		defer parallel.Add(-1)
		for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
		}
		time.Sleep(time.Millisecond)
		if strings.HasPrefix(key, "0500") {
			return errors.New("disk on fire")
		}
		return nil
	}}
	resp, answer := g.deleteObjects(t, "/bkt?delete", body.String())
	var result struct {
		Deleted []struct{ Key string }
		Error   []struct{ Key, Code string }
	}
	if err := xml.Unmarshal([]byte(answer), &result); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, %v", resp.StatusCode, err)
	}
	if len(result.Deleted) != maxDeletedObjects-1 || len(result.Error) != 1 || result.Error[0].Code != "InternalError" || !strings.HasPrefix(result.Error[0].Key, "0500") {
		t.Errorf("%d deleted, errors %.200v", len(result.Deleted), result.Error)
	}
	if !slices.IsSortedFunc(result.Deleted, func(a, b struct{ Key string }) int { return strings.Compare(a.Key, b.Key) }) {
		t.Error("the answer is not in the order of the request")
	}
	if n := len(g.store.buckets["bkt"]); n != 3 { // with those of the test gateway
		t.Errorf("%d objects are left", n)
	}
	if n := most.Load(); n < 2 || n > parallelObjectDelete {
		t.Errorf("%d objects were deleted at the same time", n)
	}
	g.Close()
	if strings.Contains(answer, "fire") || !strings.Contains(g.log.String(), "disk on fire") {
		t.Errorf("the reason must be in the log only: %.300s", g.log.String())
	}
}

func TestDeleteObjectsSDK(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	client := g.signedClient(t)
	bucket := aws.String("bkt")
	for _, algorithm := range []types.ChecksumAlgorithm{"", types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmCrc64nvme, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256} {
		var objects []types.ObjectIdentifier
		for _, key := range []string{"a//b ảnh+1", "a<b>&\r\n", "x"} {
			if _, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: bucket, Key: &key, Body: strings.NewReader("data")}); err != nil {
				t.Fatal(err)
			}
			objects = append(objects, types.ObjectIdentifier{Key: &key})
		}
		objects[2].ETag = aws.String("other")
		out, err := client.DeleteObjects(t.Context(), &s3.DeleteObjectsInput{Bucket: bucket, ChecksumAlgorithm: algorithm, Delete: &types.Delete{Objects: objects}})
		if err != nil {
			t.Fatalf("DeleteObjects with %s: %v", algorithm, err)
		}
		if len(out.Deleted) != 2 || *out.Deleted[0].Key != *objects[0].Key || *out.Deleted[1].Key != *objects[1].Key || len(out.Errors) != 1 || *out.Errors[0].Code != "PreconditionFailed" {
			t.Errorf("DeleteObjects with %s: %+v", algorithm, out)
		}
	}
	if left := g.filesLeft(t, volume); left != 1 {
		t.Errorf("%d files are left", left)
	}
}
