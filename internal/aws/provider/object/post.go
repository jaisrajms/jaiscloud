package object

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"

	"jaiscloud/internal/model"
)

// PostObject implements the browser-based S3 POST Object upload. The codec
// parses the multipart form into PutObject-compatible params; this handler
// stores the object and applies the success response semantics.
func (p *ObjectProvider) PostObject(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	fields, _ := nr.Params["_s3_post_fields"].(map[string]string)
	resp, err := p.PutObject(ctx, nr)
	if err != nil {
		return nil, err
	}
	bucket := strParam(nr.Params, "_bucket")
	key := strParam(nr.Params, "_key")
	etag, _ := resp.Data["ETag"].(string)

	data := make(map[string]any, len(resp.Data)+6)
	for k, v := range resp.Data {
		data[k] = v
	}

	status := 204
	location := ""
	redirect := fields["success_action_redirect"]
	if redirect == "" {
		redirect = fields["redirect"]
	}
	if redirect != "" {
		if loc, ok := postSuccessRedirect(redirect, bucket, key, etag); ok {
			status = 303
			location = loc
		}
	}
	if status != 303 {
		switch fields["success_action_status"] {
		case "200":
			status = 200
		case "201":
			status = 201
		default:
			status = 204
		}
		scheme := model.RequestScheme(nr.Raw)
		host := ""
		if nr.Raw != nil {
			host = nr.Raw.Host
		}
		if host == "" {
			host = fmt.Sprintf("localhost:%d", nr.Port)
		}
		location = postObjectLocation(scheme, host, bucket, key)
	}
	if status == 201 {
		data["_post_location"] = location
		data["_post_bucket"] = bucket
		data["_post_key"] = key
	}
	data["_post_status"] = status
	if location != "" {
		data["_post_redirect"] = location
	}
	return &model.ProviderResponse{HTTPStatus: status, Data: data}, nil
}

func postObjectLocation(scheme, host, bucket, key string) string {
	encodedKey := encodeS3PostPath(key)
	hostOnly := host
	if h, _, err := net.SplitHostPort(host); err == nil {
		hostOnly = h
	}
	lowerHost := strings.ToLower(hostOnly)
	lowerBucket := strings.ToLower(bucket)
	virtualHosted := strings.Contains(lowerHost, ".s3.") || strings.HasPrefix(lowerHost, lowerBucket+".")
	if virtualHosted {
		return scheme + "://" + host + "/" + encodedKey
	}
	return scheme + "://" + host + "/" + encodeS3PostSegment(bucket) + "/" + encodedKey
}

func encodeS3PostPath(key string) string {
	parts := strings.Split(key, "/")
	for i, part := range parts {
		parts[i] = encodeS3PostSegment(part)
	}
	return strings.Join(parts, "/")
}

func encodeS3PostSegment(segment string) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(segment); i++ {
		c := segment[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0f])
	}
	return b.String()
}

func postSuccessRedirect(raw, bucket, key, etag string) (string, bool) {
	u, err := url.Parse(raw)
	if err != nil || !u.IsAbs() || u.Host == "" {
		return "", false
	}
	params := "bucket=" + encodeS3PostSegment(bucket) +
		"&key=" + encodeS3PostSegment(key) +
		"&etag=" + encodeS3PostSegment(etag)
	if u.RawQuery != "" {
		u.RawQuery += "&" + params
	} else {
		u.RawQuery = params
	}
	return u.String(), true
}
