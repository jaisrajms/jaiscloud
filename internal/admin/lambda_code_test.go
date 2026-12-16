package admin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
)

type captureCodeFetcher struct {
	account, function, qualifier string
	layer                        string
	version                      int64
}

func (c *captureCodeFetcher) GetFunctionCodeZip(_ context.Context, account, functionName, qualifier string) ([]byte, error) {
	c.account, c.function, c.qualifier = account, functionName, qualifier
	return []byte("zip"), nil
}

func (c *captureCodeFetcher) GetLayerCodeZip(_ context.Context, account, layerName string, version int64) ([]byte, error) {
	c.account, c.layer, c.version = account, layerName, version
	return []byte("layer"), nil
}

func TestLambdaCodeHandlerDecodesPercentEncodedQualifier(t *testing.T) {
	f := &captureCodeFetcher{}
	h := &Handler{}
	h.SetLambdaCodeFetcher(f)
	r := chi.NewRouter()
	r.Get("/lambda/code/{account}/{function}/{qualifier}", h.LambdaCodeHandler)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/lambda/code/000000000000/probe/%24LATEST", nil)
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if f.account != "000000000000" || f.function != "probe" || f.qualifier != "$LATEST" {
		t.Fatalf("decoded params = %q/%q/%q", f.account, f.function, f.qualifier)
	}
}
