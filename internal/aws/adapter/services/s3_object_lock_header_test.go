package services

import (
	"net/http"
	"testing"
)

func TestS3Decode_CreateBucketCaptureObjectLockHeader(t *testing.T) {
	c := &S3Codec{}
	req := newS3Req(http.MethodPut, "http://locked.s3.us-east-1.amazonaws.com/", "locked.s3.us-east-1.amazonaws.com")
	req.Header.Set("x-amz-bucket-object-lock-enabled", "true")
	nr, err := c.Decode(req, []byte{})
	if err != nil {
		t.Fatal(err)
	}
	if nr.Action != "CreateBucket" {
		t.Fatalf("action = %q", nr.Action)
	}
	if nr.Params["_object_lock_enabled"] != "true" {
		t.Fatalf("object lock header not captured: %#v", nr.Params)
	}
}
