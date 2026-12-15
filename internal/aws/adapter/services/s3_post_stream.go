package services

import (
	"io"
	"mime"
	"net/http"
	"strings"

	"jaiscloud/internal/model"
)

const (
	s3PostMaxLineBytes  = 16 * 1024
	s3PostMaxFieldBytes = 1 << 20
)

// countedByteReader counts payload bytes returned from the underlying request
// body. The multipart header/field parser reads byte-by-byte so the byte count
// is exact when the file part begins, which lets a known Content-Length yield
// the file size before any file body is consumed.
type countedByteReader struct {
	r          io.Reader
	consumed   int64
	pendingErr error
}

func (c *countedByteReader) Read(p []byte) (int, error) {
	if c.pendingErr != nil {
		err := c.pendingErr
		c.pendingErr = nil
		return 0, err
	}
	n, err := c.r.Read(p)
	c.consumed += int64(n)
	return n, err
}

func (c *countedByteReader) ReadByte() (byte, error) {
	if c.pendingErr != nil {
		err := c.pendingErr
		c.pendingErr = nil
		return 0, err
	}
	var b [1]byte
	for {
		n, err := c.r.Read(b[:])
		if n > 0 {
			c.consumed++
			if err != nil {
				c.pendingErr = err
			}
			return b[0], nil
		}
		if err != nil {
			return 0, err
		}
	}
}

func (c *countedByteReader) readLine(max int) (string, error) {
	var b []byte
	for {
		ch, err := c.ReadByte()
		if err != nil {
			if err == io.EOF && len(b) == 0 {
				return "", io.EOF
			}
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return "", s3IncompleteBodyError()
			}
			return "", err
		}
		if ch == '\n' {
			line := string(b)
			line = strings.TrimSuffix(line, "\r")
			return line, nil
		}
		if len(b) >= max {
			return "", model.NewProviderError("InvalidArgument", "The POST form header is too large.", http.StatusBadRequest)
		}
		b = append(b, ch)
	}
}

// S3PostFileReader streams the uploaded file part of a browser POST without
// buffering it, validates the closing multipart boundary, enforces single-file
// and file-last rules, and applies the policy content-length-range bounds on
// the exact file size as it streams.
type S3PostFileReader struct {
	src         *countedByteReader
	closer      io.Closer
	delimiter   []byte
	buf         []byte
	scanning    bool
	done        bool
	err         error
	bytesRead   int64
	hasRange    bool
	minLen      int64
	maxLen      int64
	nextReadErr error
}

// SetContentLengthRange applies exact streaming bounds to the file size.
func (f *S3PostFileReader) SetContentLengthRange(minLen, maxLen int64) {
	f.hasRange = true
	f.minLen = minLen
	f.maxLen = maxLen
}

func (f *S3PostFileReader) Read(p []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	if f.done {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if f.scanning {
			if idx := indexBytes(f.buf, f.delimiter); idx >= 0 {
				if idx > 0 {
					return f.emit(p, idx)
				}
				f.buf = f.buf[len(f.delimiter):]
				f.scanning = false
				if err := f.finishClosing(); err != nil {
					f.err = err
					return 0, err
				}
				continue
			}
			safe := len(f.buf) - (len(f.delimiter) - 1)
			if safe > 0 {
				return f.emit(p, safe)
			}
			if err := f.fill(); err != nil {
				f.err = err
				return 0, err
			}
			continue
		}
		if f.done {
			return 0, io.EOF
		}
		// finishClosing sets done on success.
		continue
	}
}

func (f *S3PostFileReader) emit(p []byte, available int) (int, error) {
	n := available
	if n > len(p) {
		n = len(p)
	}
	if f.hasRange && f.bytesRead+int64(n) > f.maxLen {
		err := &model.ProviderError{
			Code:       "EntityTooLarge",
			Message:    "Your proposed upload exceeds the maximum allowed size",
			HTTPStatus: http.StatusBadRequest,
		}
		return 0, err
	}
	copy(p, f.buf[:n])
	f.buf = f.buf[n:]
	f.bytesRead += int64(n)
	return n, nil
}

func (f *S3PostFileReader) fill() error {
	if f.nextReadErr != nil {
		err := f.nextReadErr
		f.nextReadErr = nil
		return f.mapReadErr(err)
	}
	tmp := make([]byte, 32*1024)
	n, err := f.src.Read(tmp)
	if n > 0 {
		f.buf = append(f.buf, tmp[:n]...)
		if err != nil {
			f.nextReadErr = err
		}
		return nil
	}
	if err != nil {
		return f.mapReadErr(err)
	}
	return nil
}

func (f *S3PostFileReader) mapReadErr(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return s3IncompleteBodyError()
	}
	return err
}

func (f *S3PostFileReader) nextByte() (byte, error) {
	if len(f.buf) > 0 {
		b := f.buf[0]
		f.buf = f.buf[1:]
		return b, nil
	}
	if f.nextReadErr != nil {
		err := f.nextReadErr
		f.nextReadErr = nil
		return 0, err
	}
	return f.src.ReadByte()
}

func (f *S3PostFileReader) finishClosing() error {
	b1, err := f.nextByte()
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return s3IncompleteBodyError()
		}
		return err
	}
	if b1 != '-' {
		if b1 == '\r' {
			// The part was followed by another multipart part, violating the
			// AWS POST Object rule that the file part must be last and single.
			return model.NewProviderError("InvalidArgument",
				"Bucket POST must contain a single file field and the file part must be last.", http.StatusBadRequest)
		}
		return s3IncompleteBodyError()
	}
	b2, err := f.nextByte()
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return s3IncompleteBodyError()
		}
		return err
	}
	if b2 != '-' {
		return s3IncompleteBodyError()
	}
	// Consume the optional CRLF after the closing boundary, then require EOF
	// (no epilogue or additional parts).
	b3, err := f.nextByte()
	if err != nil {
		if err == io.EOF {
			return f.finalize()
		}
		if err == io.ErrUnexpectedEOF {
			return s3IncompleteBodyError()
		}
		return err
	}
	if b3 == '\r' {
		b4, err := f.nextByte()
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return s3IncompleteBodyError()
			}
			return err
		}
		if b4 != '\n' {
			return s3IncompleteBodyError()
		}
		if _, err := f.nextByte(); err != nil {
			if err == io.EOF {
				return f.finalize()
			}
			if err == io.ErrUnexpectedEOF {
				return s3IncompleteBodyError()
			}
			return err
		}
		return s3IncompleteBodyError()
	}
	if b3 == '\n' {
		if _, err := f.nextByte(); err != nil {
			if err == io.EOF {
				return f.finalize()
			}
			if err == io.ErrUnexpectedEOF {
				return s3IncompleteBodyError()
			}
			return err
		}
		return s3IncompleteBodyError()
	}
	return s3IncompleteBodyError()
}

func (f *S3PostFileReader) finalize() error {
	if f.hasRange && f.bytesRead < f.minLen {
		return &model.ProviderError{
			Code:       "EntityTooSmall",
			Message:    "Your proposed upload is smaller than the minimum allowed size",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	f.done = true
	return nil
}

func (f *S3PostFileReader) Close() error {
	if f.closer != nil {
		return f.closer.Close()
	}
	return nil
}

func indexBytes(haystack, needle []byte) int {
	if len(needle) == 0 {
		return 0
	}
	// Small bounded buffers: scan directly without importing bytes-only magic.
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := range needle {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

type parsedS3Post struct {
	fields          map[string]string
	filename        string
	fileContentType string
	fileSize        int64
	file            *S3PostFileReader
}

func parseS3PostMultipart(src io.Reader, contentLength int64, boundary string, closer io.Closer) (*parsedS3Post, error) {
	reader := &countedByteReader{r: src}
	firstLine, err := reader.readLine(s3PostMaxLineBytes)
	if err != nil {
		if err == io.EOF {
			return nil, s3IncompleteBodyError()
		}
		if pe, ok := err.(*model.ProviderError); ok {
			return nil, pe
		}
		return nil, s3IncompleteBodyError()
	}
	if firstLine != "--"+boundary {
		return nil, model.NewProviderError("InvalidArgument",
			"The POST request body is not a valid multipart form.", http.StatusBadRequest)
	}
	fields := map[string]string{}
	delimiter := []byte("\r\n--" + boundary)
	for {
		headers := map[string]string{}
		headerBytes := 0
		for {
			line, err := reader.readLine(s3PostMaxLineBytes)
			if err != nil {
				if pe, ok := err.(*model.ProviderError); ok {
					return nil, pe
				}
				return nil, s3IncompleteBodyError()
			}
			if line == "" {
				break
			}
			headerBytes += len(line)
			if headerBytes > s3PostMaxLineBytes {
				return nil, model.NewProviderError("InvalidArgument", "The POST form header is too large.", http.StatusBadRequest)
			}
			colon := strings.IndexByte(line, ':')
			if colon <= 0 {
				return nil, model.NewProviderError("InvalidArgument",
					"The POST request body is not a valid multipart form.", http.StatusBadRequest)
			}
			headers[strings.ToLower(strings.TrimSpace(line[:colon]))] = strings.TrimSpace(line[colon+1:])
		}
		disposition := headers["content-disposition"]
		if disposition == "" {
			return nil, model.NewProviderError("InvalidArgument",
				"The POST request body is not a valid multipart form.", http.StatusBadRequest)
		}
		_, dispParams, err := mime.ParseMediaType(disposition)
		if err != nil {
			return nil, model.NewProviderError("InvalidArgument",
				"The POST request body is not a valid multipart form.", http.StatusBadRequest)
		}
		name := dispParams["name"]
		filename, hasFilename := dispParams["filename"]
		if hasFilename || strings.EqualFold(name, "file") {
			fileSize := int64(-1)
			if contentLength >= 0 {
				remaining := contentLength - reader.consumed
				// Closing multipart suffix: "\r\n--<boundary>--\r\n" (or
				// without the trailing CRLF from lenient clients).
				suffixWithCRLF := int64(len(boundary) + 8)
				suffixNoCRLF := int64(len(boundary) + 6)
				if remaining < suffixNoCRLF {
					return nil, s3IncompleteBodyError()
				}
				fileSize = remaining - suffixWithCRLF
				if fileSize < 0 {
					fileSize = remaining - suffixNoCRLF
				}
			}
			fr := &S3PostFileReader{
				src:       reader,
				closer:    closer,
				delimiter: delimiter,
				scanning:  true,
			}
			return &parsedS3Post{
				fields:          fields,
				filename:        filename,
				fileContentType: headers["content-type"],
				fileSize:        fileSize,
				file:            fr,
			}, nil
		}
		value, more, err := readS3PostFieldValue(reader, delimiter, s3PostMaxFieldBytes)
		if err != nil {
			return nil, err
		}
		lower := strings.ToLower(name)
		if lower != "" {
			if existing, ok := fields[lower]; ok {
				fields[lower] = existing + "," + value
			} else {
				fields[lower] = value
			}
		}
		if !more {
			return nil, model.NewProviderError("InvalidArgument",
				"Bucket POST must contain a file field.", http.StatusBadRequest)
		}
	}
}

func readS3PostFieldValue(reader *countedByteReader, delimiter []byte, max int) (string, bool, error) {
	buf := make([]byte, 0, 256)
	for {
		ch, err := reader.ReadByte()
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return "", false, s3IncompleteBodyError()
			}
			return "", false, err
		}
		buf = append(buf, ch)
		if len(buf) > max+len(delimiter) {
			return "", false, model.NewProviderError("InvalidArgument", "The POST form field is too large.", http.StatusBadRequest)
		}
		if len(buf) >= len(delimiter) && equalTrailing(buf, delimiter) {
			value := string(buf[:len(buf)-len(delimiter)])
			next, err := reader.ReadByte()
			if err != nil {
				return "", false, s3IncompleteBodyError()
			}
			if next == '\r' {
				lf, err := reader.ReadByte()
				if err != nil || lf != '\n' {
					return "", false, s3IncompleteBodyError()
				}
				return value, true, nil
			}
			if next == '-' {
				dash, err := reader.ReadByte()
				if err != nil || dash != '-' {
					return "", false, s3IncompleteBodyError()
				}
				if err := consumeS3PostClosing(reader); err != nil {
					return "", false, err
				}
				return value, false, nil
			}
			return "", false, s3IncompleteBodyError()
		}
	}
}

func equalTrailing(buf, suffix []byte) bool {
	offset := len(buf) - len(suffix)
	for i := range suffix {
		if buf[offset+i] != suffix[i] {
			return false
		}
	}
	return true
}

func consumeS3PostClosing(reader *countedByteReader) error {
	b, err := reader.ReadByte()
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return nil
	}
	if err != nil {
		return err
	}
	if b == '\r' {
		lf, err := reader.ReadByte()
		if err != nil || lf != '\n' {
			return s3IncompleteBodyError()
		}
		b, err = reader.ReadByte()
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil
		}
		if err != nil {
			return err
		}
		return s3IncompleteBodyError()
	}
	if b == '\n' {
		b, err = reader.ReadByte()
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil
		}
		if err != nil {
			return err
		}
		return s3IncompleteBodyError()
	}
	return s3IncompleteBodyError()
}

func abandonS3PostRequestBody(r *http.Request) {
	if r == nil {
		return
	}
	if r.Body != nil && r.Body != http.NoBody {
		_ = r.Body.Close()
	}
	r.Body = http.NoBody
}

func expandS3PostFilename(fields map[string]string, filename string) {
	base := filename
	if idx := strings.LastIndexAny(base, `/\`); idx >= 0 {
		base = base[idx+1:]
	}
	for name, value := range fields {
		switch name {
		case "policy", "x-amz-signature", "x-amz-algorithm", "x-amz-credential", "x-amz-date", "x-amz-security-token":
			continue
		}
		if strings.Contains(value, "${filename}") {
			fields[name] = strings.ReplaceAll(value, "${filename}", base)
		}
	}
}

func applyS3PostFields(params map[string]any, fields map[string]string) {
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	// deterministic precedence for aliases (x-amz-* after unprefixed forms)
	for i := 0; i < len(names); i++ {
		for j := i + 1; j < len(names); j++ {
			if names[j] < names[i] {
				names[i], names[j] = names[j], names[i]
			}
		}
	}
	for _, name := range names {
		value := fields[name]
		switch {
		case strings.HasPrefix(name, "x-ignore-"):
			continue
		case strings.HasPrefix(name, "x-amz-meta-"):
			params["_meta_"+strings.TrimPrefix(name, "x-amz-meta-")] = value
		case name == "acl" || name == "x-amz-acl":
			params["_acl"] = value
		case strings.HasPrefix(name, "x-amz-grant-"):
			params["_"+strings.ReplaceAll(strings.TrimPrefix(name, "x-amz-"), "-", "_")] = value
		case name == "tagging" || name == "x-amz-tagging":
			params["_tagging"] = value
		case name == "x-amz-tagging-directive":
			params["_tagging_directive"] = value
		case name == "cache-control":
			params["_cache_control"] = value
		case name == "content-disposition":
			params["_content_disposition"] = value
		case name == "content-encoding":
			params["_content_encoding"] = value
		case name == "content-language":
			params["_content_language"] = value
		case name == "expires":
			params["_expires"] = value
		case name == "x-amz-storage-class":
			params["_storage_class"] = value
		case name == "website-redirect-location" || name == "x-amz-website-redirect-location":
			params["_website_redirect_location"] = value
		case name == "x-amz-object-lock-mode":
			params["_lock_mode"] = value
		case name == "x-amz-object-lock-retain-until-date":
			params["_lock_retain_until_date"] = value
		case name == "x-amz-object-lock-legal-hold":
			params["_lock_legal_hold"] = value
		case name == "x-amz-server-side-encryption" ||
			strings.HasPrefix(name, "x-amz-server-side-encryption-"):
			params["_"+strings.ReplaceAll(strings.TrimPrefix(name, "x-amz-"), "-", "_")] = value
		}
	}
}
