package objstore

import (
	"testing"

	"github.com/minio/minio-go/v7/pkg/credentials"

	"tierlog/internal/config"
)

func TestS3CredentialsStaticWhenKeySet(t *testing.T) {
	c := credsFor(config.S3{AccessKey: "minioadmin", SecretKey: "minioadmin"})
	v, err := c.Get()
	if err != nil {
		t.Fatal(err)
	}
	if v.AccessKeyID != "minioadmin" || v.SignerType != credentials.SignatureV4 {
		t.Fatalf("want static V4 minioadmin, got id=%q signer=%v", v.AccessKeyID, v.SignerType)
	}
}

func TestS3CredentialsIAMWhenKeyEmpty(t *testing.T) {
	c := credsFor(config.S3{})
	// A fresh IAM provider has fetched nothing yet, so it reports expired;
	// static keys never expire. No network call is made here.
	if !c.IsExpired() {
		t.Fatal("empty key should select the IAM provider (expired until first fetch), not static keys")
	}
}
