package s3api

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
