package services

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"strings"
	"testing"

	"jaiscloud/internal/model"
)

type countingStream struct {
	r     io.Reader
	count int64
}

func (c *countingStream) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.count += int64(n)
	return n, err
}

func writeStreamForm(t *testing.T, fields [][2]string, fileField, filename string, fileData []byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range fields {
		if err := mw.WriteField(f[0], f[1]); err != nil {
			t.Fatalf("field: %v", err)
		}
	}
	fw, err := mw.CreateFormFile(fileField, filename)
	if err != nil {
		t.Fatalf("file: %v", err)
	}
	if _, err := fw.Write(fileData); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return buf.Bytes(), mw.FormDataContentType()
}

func TestParseS3PostMultipartStreamsWithoutBufferingFile(t *testing.T) {
	fileData := bytes.Repeat([]byte("0123456789abcdef"), 16*1024)
	body, ctype := writeStreamForm(t, [][2]string{
		{"key", "uploads/${filename}"},
		{"acl", "private"},
		{"x-amz-meta-dup", "a"},
		{"x-amz-meta-dup", "b"},
	}, "file", `dir\sub\file name.bin`, fileData)
	_, params, err := mime.ParseMediaType(ctype)
	if err != nil || params["boundary"] == "" {
		t.Fatalf("parse content type: %v", err)
	}
	counting := &countingStream{r: bytes.NewReader(body)}
	parsed, err := parseS3PostMultipart(counting, int64(len(body)), params["boundary"], nil)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.fileSize != int64(len(fileData)) {
		t.Fatalf("fileSize=%d want %d", parsed.fileSize, len(fileData))
	}
	if parsed.fields["x-amz-meta-dup"] != "a,b" {
		t.Fatalf("duplicate field = %q", parsed.fields["x-amz-meta-dup"])
	}
	expandS3PostFilename(parsed.fields, parsed.filename)
	if parsed.fields["key"] != "uploads/file name.bin" {
		t.Fatalf("expanded key = %q", parsed.fields["key"])
	}
	// Parsing must stop at the file part header and consume only the fields.
	if counting.count >= int64(len(body))-int64(len(fileData)) {
		t.Fatalf("parser consumed %d bytes; total=%d file=%d (buffered file)", counting.count, len(body), len(fileData))
	}
	got, err := io.ReadAll(parsed.file)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !bytes.Equal(got, fileData) {
		t.Fatalf("file content mismatch: got %d bytes want %d", len(got), len(fileData))
	}
	if err := parsed.file.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestParseS3PostMultipartContentLengthRangeBoundsStreaming(t *testing.T) {
	fileData := bytes.Repeat([]byte("x"), 256*1024)
	body, ctype := writeStreamForm(t, [][2]string{{"key", "big.bin"}}, "file", "big.bin", fileData)
	_, params, _ := mime.ParseMediaType(ctype)
	counting := &countingStream{r: bytes.NewReader(body)}
	parsed, err := parseS3PostMultipart(counting, int64(len(body)), params["boundary"], nil)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	parsed.file.SetContentLengthRange(1, 1024)
	_, err = io.ReadAll(parsed.file)
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "EntityTooLarge" || pe.HTTPStatus != 400 {
		t.Fatalf("range error = %#v", err)
	}
	if counting.count >= int64(len(body))/2 {
		t.Fatalf("bounded streaming read %d of %d bytes", counting.count, len(body))
	}
}

func TestParseS3PostMultipartRejectsExtraPartAfterFile(t *testing.T) {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("key", "k")
	fw, _ := mw.CreateFormFile("file", "k")
	_, _ = fw.Write([]byte("file data"))
	_ = mw.WriteField("acl", "private")
	_ = mw.Close()
	_, params, _ := mime.ParseMediaType(mw.FormDataContentType())
	parsed, err := parseS3PostMultipart(bytes.NewReader(buf.Bytes()), int64(buf.Len()), params["boundary"], nil)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	_, err = io.ReadAll(parsed.file)
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "InvalidArgument" {
		t.Fatalf("extra part error = %#v", err)
	}
}

func TestParseS3PostMultipartMalformedFailsClosed(t *testing.T) {
	cases := map[string]string{
		"bad prefix":     "not-a-boundary\r\n",
		"truncated":      "--b\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nk",
		"bad field line": "--b\r\nmissing-colon\r\n\r\nx\r\n--b--\r\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parseS3PostMultipart(strings.NewReader(body), int64(len(body)), "b", nil)
			var pe *model.ProviderError
			if !errors.As(err, &pe) || (pe.Code != "InvalidArgument" && pe.Code != "IncompleteBody") {
				t.Fatalf("error = %#v", err)
			}
		})
	}
}

func TestDecodeAWSChunkedStrictMalformed(t *testing.T) {
	for _, body := range []string{
		"zz\r\nhello\r\n0\r\n\r\n",
		"5\r\nhel",
		"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:abc\r\n",
		"5\r\nhello\r\n0\r\n\r\nextra",
	} {
		_, err := decodeAWSChunkedStrict([]byte(body))
		var pe *model.ProviderError
		if !errors.As(err, &pe) || pe.Code != "IncompleteBody" || pe.HTTPStatus != 400 {
			t.Fatalf("body %q error = %#v", body, err)
		}
	}
}
