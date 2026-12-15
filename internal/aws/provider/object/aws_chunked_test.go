package object

import (
	"errors"
	"io"
	"strings"
	"testing"

	"jaiscloud/internal/model"
)

func TestAWSChunkedReaderTruncatedReturnsIncompleteBody(t *testing.T) {
	for name, body := range map[string]string{
		"truncated data":   "5\r\nhel",
		"missing zero":     "5\r\nhello\r\n",
		"invalid chunk":    "zz\r\nhello\r\n0\r\n\r\n",
		"truncated header": "5;chunk-signature=abc",
	} {
		t.Run(name, func(t *testing.T) {
			r := newAWSChunkedReader(strings.NewReader(body))
			_, err := io.ReadAll(r)
			var pe *model.ProviderError
			if !errors.As(err, &pe) || pe.Code != "IncompleteBody" || pe.HTTPStatus != 400 {
				t.Fatalf("error = %#v, want IncompleteBody 400", err)
			}
		})
	}
}
