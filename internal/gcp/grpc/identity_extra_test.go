package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestBearerTokenFromMetadata(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer abc.def.ghi"))
	tok, ok := BearerTokenFromMetadata(ctx)
	if !ok || tok != "abc.def.ghi" {
		t.Fatalf("BearerTokenFromMetadata = (%q,%v), want token", tok, ok)
	}
	ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Basic xyz"))
	if _, ok := BearerTokenFromMetadata(ctx); ok {
		t.Fatal("non-bearer metadata accepted")
	}
	if _, ok := BearerTokenFromMetadata(context.Background()); ok {
		t.Fatal("missing metadata accepted")
	}
}
