package authz

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/model"
)

// Request is the transport-neutral view of an AWS request used by the
// operation, resource and condition resolvers. Callers normally build it with
// RequestFromNormalized; tests and service hooks may construct it directly.
type Request struct {
	Service string
	Action  string

	Method  string
	Path    string
	Query   url.Values
	Headers http.Header
	Body    []byte
	Params  map[string]any

	Region    string
	AccountID string
	Partition string

	// Raw is the original HTTP request when available. It is used for remote
	// address, TLS state and as a fallback for method/path/query/headers.
	Raw *http.Request

	RemoteAddr string
	TLS        bool

	// Service-to-service context (cross-resource fan-out).
	SourceArn        string
	SourceAccount    string
	ServicePrincipal string
	ViaAWSService    bool
	ViaAWSMCPService bool

	// ResourceTags holds tags of the primary resource when a service provider
	// supplies them for aws:ResourceTag condition keys.
	ResourceTags map[string]string

	// ResourceAccount optionally identifies the owning account of the primary
	// resource (for example an S3 bucket owner) for ResourceAccount keys.
	ResourceAccount string

	// CallerUserName/CallerARN identify an authenticated IAM user caller for
	// operations whose request member (for example UserName) is omitted and
	// defaults to the calling principal. The filter fills them from Principal.
	CallerUserName string
	CallerARN      string

	// S3ObjectTags/S3BucketTags carry split S3 tag maps for S3 condition keys.
	S3ObjectTags map[string]string
	S3BucketTags map[string]string
}

// RequestFromNormalized adapts a decoded NormalizedRequest (and optional raw
// body supplied by the gateway) into a Request.
func RequestFromNormalized(nr *model.NormalizedRequest, body []byte) Request {
	req := Request{}
	if nr == nil {
		return req
	}
	req.Service = nr.Service
	req.Action = nr.Action
	req.Region = nr.Region
	req.AccountID = nr.AccountID
	req.Partition = strings.TrimSpace(nr.GetMeta("aws_partition"))
	req.Params = nr.Params
	req.Body = body
	req.SourceArn = nr.SourceArn
	req.SourceAccount = nr.SourceAccount
	req.ServicePrincipal = nr.ServicePrincipal
	// Internal/service-to-service dispatches (seams set OriginInternal and/or a
	// service principal) are marked aws:ViaAWSService=true; direct client
	// calls remain false.
	req.ViaAWSService = nr.Origin == model.OriginInternal || nr.ServicePrincipal != ""
	if nr.Raw != nil {
		req.Raw = nr.Raw
		req.Method = nr.Raw.Method
		if nr.Raw.URL != nil {
			req.Path = nr.Raw.URL.Path
			req.Query = nr.Raw.URL.Query()
		}
		req.Headers = nr.Raw.Header
		req.RemoteAddr = nr.Raw.RemoteAddr
		req.TLS = nr.Raw.TLS != nil || (nr.Raw.URL != nil && strings.EqualFold(nr.Raw.URL.Scheme, "https"))
	}
	if req.Body == nil && nr.Params != nil {
		if raw, ok := nr.Params["_body"].([]byte); ok {
			req.Body = raw
		}
	}
	return req
}

func (r Request) partition() string {
	if r.Partition != "" {
		return r.Partition
	}
	return "aws"
}

func (r Request) region() string {
	if r.Region != "" {
		return r.Region
	}
	return "*"
}

func (r Request) account() string {
	if r.AccountID != "" {
		return r.AccountID
	}
	return "*"
}

// memberIndex indexes request data for table-driven member lookup.
type memberIndex struct {
	req Request

	query    url.Values
	form     url.Values
	headers  http.Header
	pathVals map[string][]string

	bodyValue any
	xmlValue  any

	paramsFlat map[string][]string
	formFlat   map[string][]string
	queryFlat  map[string][]string
	bodyFlat   map[string][]string
	xmlFlat    map[string][]string
}

func newMemberIndex(req Request) *memberIndex {
	ix := &memberIndex{
		req:        req,
		query:      req.Query,
		form:       url.Values{},
		headers:    req.Headers,
		pathVals:   map[string][]string{},
		paramsFlat: map[string][]string{},
		formFlat:   map[string][]string{},
		queryFlat:  map[string][]string{},
		bodyFlat:   map[string][]string{},
		xmlFlat:    map[string][]string{},
	}
	if ix.query == nil && req.Raw != nil && req.Raw.URL != nil {
		ix.query = req.Raw.URL.Query()
	}
	if ix.headers == nil && req.Raw != nil {
		ix.headers = req.Raw.Header
	}
	if ix.query != nil {
		flattenValues(ix.queryFlat, "", ix.query)
	}
	if req.Params != nil {
		flattenAnyMap(ix.paramsFlat, "", req.Params)
	}
	body := req.Body
	if len(body) == 0 && req.Params != nil {
		if raw, ok := req.Params["_body"].([]byte); ok {
			body = raw
		}
	}
	if len(body) > 0 {
		ix.parseBody(body)
	}
	return ix
}

func (ix *memberIndex) parseBody(body []byte) {
	ct := ""
	if ix.headers != nil {
		ct = strings.ToLower(ix.headers.Get("Content-Type"))
		if ct == "" {
			for k, v := range ix.headers {
				if strings.EqualFold(k, "Content-Type") && len(v) > 0 {
					ct = strings.ToLower(v[0])
					break
				}
			}
		}
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return
	}
	first := trimmed[0]
	if first == '{' || first == '[' || strings.Contains(ct, "json") {
		var v any
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&v); err == nil {
			var extra any
			if dec.Decode(&extra) == io.EOF {
				ix.bodyValue = v
				flattenAny(ix.bodyFlat, "", v)
				return
			}
		}
	}
	if first == '<' || strings.Contains(ct, "xml") {
		if v, ok := parseXMLValue(trimmed); ok {
			ix.xmlValue = v
			flattenAny(ix.xmlFlat, "", v)
			return
		}
	}
	if strings.Contains(ct, "application/x-www-form-urlencoded") || first != '<' && first != '{' && first != '[' {
		if form, err := url.ParseQuery(string(body)); err == nil && len(form) > 0 {
			ix.form = form
			flattenValues(ix.formFlat, "", form)
		}
	}
}

const (
	maxXMLDepth     = 64
	maxXMLNodes     = 4096
	maxXMLTotalText = 1 << 20
)

// parseXMLValue parses an XML document into a generic map/string tree. Depth,
// node count and total text are bounded so hostile bodies cannot exhaust the
// stack or memory.
func parseXMLValue(raw []byte) (any, bool) {
	dec := xml.NewDecoder(bytes.NewReader(raw))
	type node struct {
		name     string
		children map[string][]*node
		order    []string
		text     strings.Builder
	}
	var stack []*node
	var root *node
	nodes := 0
	totalText := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			nodes++
			if nodes > maxXMLNodes || len(stack) >= maxXMLDepth {
				return nil, false
			}
			n := &node{name: t.Name.Local, children: map[string][]*node{}}
			if len(stack) == 0 {
				if root != nil {
					return nil, false
				}
				root = n
			} else {
				parent := stack[len(stack)-1]
				if _, ok := parent.children[n.name]; !ok {
					parent.order = append(parent.order, n.name)
				}
				parent.children[n.name] = append(parent.children[n.name], n)
			}
			stack = append(stack, n)
		case xml.CharData:
			totalText += len(t)
			if totalText > maxXMLTotalText {
				return nil, false
			}
			if len(stack) > 0 {
				stack[len(stack)-1].text.Write(t)
			}
		case xml.EndElement:
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		}
	}
	if root == nil {
		return nil, false
	}
	var convert func(*node) any
	convert = func(n *node) any {
		if len(n.children) == 0 {
			return strings.TrimSpace(n.text.String())
		}
		out := make(map[string]any, len(n.children))
		for _, name := range n.order {
			kids := n.children[name]
			if len(kids) == 1 {
				out[name] = convert(kids[0])
			} else {
				vals := make([]any, 0, len(kids))
				for _, kid := range kids {
					vals = append(vals, convert(kid))
				}
				out[name] = vals
			}
		}
		if txt := strings.TrimSpace(n.text.String()); txt != "" {
			out["#text"] = txt
		}
		return out
	}
	return convert(root), true
}

func flattenValues(dst map[string][]string, prefix string, values url.Values) {
	for k, vs := range values {
		key := strings.ToLower(k)
		if prefix != "" {
			key = strings.ToLower(prefix) + "." + key
		}
		for _, v := range vs {
			dst[key] = append(dst[key], v)
		}
	}
}

func flattenAnyMap(dst map[string][]string, prefix string, m map[string]any) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if k == "_body" {
			continue
		}
		key := k
		if prefix != "" {
			key = prefix + "." + k
		}
		flattenAny(dst, key, m[k])
	}
}

func flattenAny(dst map[string][]string, path string, value any) {
	switch v := value.(type) {
	case nil:
		return
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			next := k
			if path != "" {
				next = path + "." + k
			}
			flattenAny(dst, next, v[k])
		}
	case []any:
		for i, item := range v {
			next := fmt.Sprintf("%s.%d", path, i+1)
			flattenAny(dst, next, item)
		}
	case []string:
		if len(v) > 0 {
			lower := strings.ToLower(path)
			dst[lower] = append(dst[lower], v...)
			for i, item := range v {
				dst[fmt.Sprintf("%s.%d", lower, i+1)] = append(dst[fmt.Sprintf("%s.%d", lower, i+1)], item)
			}
		}
	case string:
		if v != "" {
			lower := strings.ToLower(path)
			dst[lower] = append(dst[lower], v)
		}
	case bool:
		lower := strings.ToLower(path)
		dst[lower] = append(dst[lower], strconv.FormatBool(v))
	case json.Number:
		lower := strings.ToLower(path)
		dst[lower] = append(dst[lower], v.String())
	case float64:
		lower := strings.ToLower(path)
		dst[lower] = append(dst[lower], strconv.FormatFloat(v, 'f', -1, 64))
	case float32:
		lower := strings.ToLower(path)
		dst[lower] = append(dst[lower], strconv.FormatFloat(float64(v), 'f', -1, 32))
	case int:
		lower := strings.ToLower(path)
		dst[lower] = append(dst[lower], strconv.Itoa(v))
	case int64:
		lower := strings.ToLower(path)
		dst[lower] = append(dst[lower], strconv.FormatInt(v, 10))
	}
}

// setPathParams installs REST route path template parameters.
func (ix *memberIndex) setPathParams(params map[string]string) {
	for k, v := range params {
		ix.pathVals[strings.ToLower(k)] = append(ix.pathVals[strings.ToLower(k)], v)
	}
}

func lastPathSegment(path string) string {
	path = strings.TrimSuffix(path, "[]")
	if i := strings.LastIndex(path, "."); i >= 0 {
		return path[i+1:]
	}
	return path
}

func camelToKebab(s string) string {
	var b strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('-')
			}
			b.WriteRune(r + ('a' - 'A'))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func addVariant(dst *[]string, seen map[string]bool, v string) {
	v = strings.TrimSpace(v)
	if v == "" {
		return
	}
	lower := strings.ToLower(v)
	if !seen[lower] {
		seen[lower] = true
		*dst = append(*dst, v)
	}
}

func nameVariants(candidates ...string) []string {
	seen := map[string]bool{}
	var out []string
	for _, c := range candidates {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		addVariant(&out, seen, c)
		trim := strings.TrimSuffix(c, "[]")
		addVariant(&out, seen, trim)
		addVariant(&out, seen, strings.ToLower(c))
		addVariant(&out, seen, camelToKebab(c))
		addVariant(&out, seen, camelToKebab(trim))
		// Also support lower-camel names used by REST-JSON wire members.
		if len(trim) > 0 {
			lowerFirst := strings.ToLower(trim[:1]) + trim[1:]
			addVariant(&out, seen, lowerFirst)
		}
		if last := lastPathSegment(c); last != c {
			addVariant(&out, seen, last)
			addVariant(&out, seen, strings.ToLower(last))
			addVariant(&out, seen, camelToKebab(last))
		}
	}
	return out
}

func lookupNested(value any, path string) []string {
	if value == nil || path == "" {
		return nil
	}
	segments := strings.Split(path, ".")
	return walkNested(value, segments)
}

func walkNested(value any, segments []string) []string {
	if len(segments) == 0 {
		return collectScalars(nil, value)
	}
	seg := segments[0]
	wildcard := seg == "*" || seg == "[]" || strings.HasSuffix(seg, "[]")
	seg = strings.TrimSuffix(seg, "[]")
	rest := segments[1:]
	switch v := value.(type) {
	case map[string]any:
		if seg == "" || wildcard && seg == "" {
			var out []string
			keys := sortedKeysAny(v)
			for _, k := range keys {
				out = append(out, walkNested(v[k], rest)...)
			}
			return out
		}
		for k, child := range v {
			if strings.EqualFold(k, seg) {
				if rest == nil || len(rest) == 0 {
					return collectScalars(nil, child)
				}
				out := walkNested(child, rest)
				if len(out) > 0 {
					return out
				}
			}
		}
		return nil
	case []any:
		var out []string
		for _, item := range v {
			out = append(out, walkNested(item, segments)...)
		}
		return out
	case []string:
		if wildcard {
			return append([]string(nil), v...)
		}
		return nil
	default:
		if len(segments) == 1 && (wildcard || seg == "") {
			return collectScalars(nil, value)
		}
		return nil
	}
}

func sortedKeysAny(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func collectScalars(dst []string, value any) []string {
	switch v := value.(type) {
	case nil:
		return dst
	case string:
		if v != "" {
			dst = append(dst, v)
		}
	case bool:
		dst = append(dst, strconv.FormatBool(v))
	case json.Number:
		dst = append(dst, v.String())
	case float64:
		dst = append(dst, strconv.FormatFloat(v, 'f', -1, 64))
	case int:
		dst = append(dst, strconv.Itoa(v))
	case int64:
		dst = append(dst, strconv.FormatInt(v, 10))
	case []any:
		for _, item := range v {
			dst = collectScalars(dst, item)
		}
	case []string:
		for _, item := range v {
			if item != "" {
				dst = append(dst, item)
			}
		}
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			dst = collectScalars(dst, v[k])
		}
	case map[string]string:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			dst = collectScalars(dst, v[k])
		}
	case []map[string]any:
		for _, item := range v {
			dst = collectScalars(dst, item)
		}
	case float32:
		dst = append(dst, strconv.FormatFloat(float64(v), 'f', -1, 32))
	case int32:
		dst = append(dst, strconv.FormatInt(int64(v), 10))
	case uint:
		dst = append(dst, strconv.FormatUint(uint64(v), 10))
	case uint64:
		dst = append(dst, strconv.FormatUint(v, 10))
	default:
		// Unsupported structs/maps/pointers are skipped rather than rendered as
		// ambiguous fmt.Sprint strings.
	}
	return dst
}

func lookupHeader(headers http.Header, candidates []string) []string {
	if headers == nil {
		return nil
	}
	var out []string
	for _, cand := range candidates {
		for k, vs := range headers {
			if strings.EqualFold(k, cand) {
				for _, v := range vs {
					if strings.TrimSpace(v) != "" {
						out = append(out, v)
					}
				}
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return out
}

func lookupURLValues(values url.Values, candidates []string) []string {
	if values == nil {
		return nil
	}
	for _, cand := range candidates {
		lower := strings.ToLower(cand)
		for k, vs := range values {
			if strings.EqualFold(k, cand) || strings.ToLower(k) == lower {
				if len(vs) > 0 {
					out := make([]string, 0, len(vs))
					for _, v := range vs {
						if v != "" {
							out = append(out, v)
						}
					}
					if len(out) > 0 {
						return out
					}
				}
			}
		}
	}
	// Numbered query protocol lists: Name.1, Name.member.1.
	for _, cand := range candidates {
		base := strings.ToLower(cand)
		keys := make([]string, 0)
		for k := range values {
			lk := strings.ToLower(k)
			if strings.HasPrefix(lk, base+".") {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 {
			continue
		}
		sortNumberedKeys(keys)
		var out []string
		for _, k := range keys {
			for _, v := range values[k] {
				if v != "" {
					out = append(out, v)
				}
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

func sortNumberedKeys(keys []string) {
	sort.SliceStable(keys, func(i, j int) bool {
		return numberedKeyLess(keys[i], keys[j])
	})
}

func numberedKeyLess(a, b string) bool {
	ai, aok := trailingNumber(a)
	bi, bok := trailingNumber(b)
	if aok && bok && ai != bi {
		return ai < bi
	}
	if aok != bok {
		return aok
	}
	return a < b
}

func trailingNumber(s string) (int, bool) {
	i := strings.LastIndexAny(s, ".[")
	if i < 0 {
		return 0, false
	}
	digits := strings.TrimRight(s[i+1:], "]")
	n, err := strconv.Atoi(digits)
	return n, err == nil
}

func flatLookup(flat map[string][]string, path string, candidates []string) []string {
	if len(flat) == 0 {
		return nil
	}
	for _, cand := range candidates {
		lower := strings.ToLower(strings.TrimSuffix(cand, "[]"))
		if vs, ok := flat[lower]; ok && len(vs) > 0 {
			return append([]string(nil), vs...)
		}
	}
	// Prefix matches for flat slice members (SecurityGroupId.1, Tags.member.1.Key).
	for _, cand := range candidates {
		base := strings.ToLower(strings.TrimSuffix(cand, "[]"))
		var keys []string
		for k := range flat {
			if k == base || strings.HasPrefix(k, base+".") {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 {
			continue
		}
		sort.Strings(keys)
		var out []string
		for _, k := range keys {
			out = append(out, flat[k]...)
		}
		if len(out) > 0 {
			return out
		}
	}
	// Regex matching of a member path against flattened indexed keys, e.g.
	// BlockDeviceMappings[].Ebs.SnapshotId -> blockdevicemappings.1.ebs.snapshotid.
	if path != "" {
		if re, ok := pathFlatRegex(path); ok {
			var keys []string
			for k := range flat {
				if re.MatchString(k) {
					keys = append(keys, k)
				}
			}
			if len(keys) > 0 {
				sortNumberedKeys(keys)
				var out []string
				for _, k := range keys {
					out = append(out, flat[k]...)
				}
				return out
			}
		}
	}
	return nil
}

func pathFlatRegex(path string) (*regexp.Regexp, bool) {
	segments := strings.Split(path, ".")
	var b strings.Builder
	b.WriteString("^")
	for i, seg := range segments {
		if i > 0 {
			b.WriteString(`(?:\.(?:member\.)?\d+)?\.`)
		}
		seg = strings.TrimSuffix(seg, "[]")
		if seg == "*" {
			b.WriteString(`[^.]+`)
			continue
		}
		// Permit optional plural 's' difference between botocore shape names
		// and wire singular/plural forms.
		lit := strings.ToLower(seg)
		if strings.HasSuffix(lit, "s") {
			b.WriteString(regexp.QuoteMeta(lit[:len(lit)-1]) + `s?`)
		} else {
			b.WriteString(regexp.QuoteMeta(lit))
		}
	}
	b.WriteString(`(?:\.\d+)?$`)
	re, err := regexp.Compile(b.String())
	if err != nil {
		return nil, false
	}
	return re, true
}

func (ix *memberIndex) valuesFor(path string, loc *data.MemberLocation) []string {
	if ix == nil {
		return nil
	}
	var nameCandidates []string
	if loc != nil && loc.Name != "" {
		nameCandidates = append(nameCandidates, loc.Name)
	}
	nameCandidates = append(nameCandidates, path)
	if loc == nil {
		return ix.lookupAny(path, nameVariants(nameCandidates...))
	}
	switch strings.ToLower(loc.In) {
	case "uri":
		return ix.lookupPath(nameCandidates)
	case "querystring":
		return lookupURLValues(ix.query, nameVariants(nameCandidates...))
	case "header":
		return lookupHeader(ix.headers, nameVariants(nameCandidates...))
	case "body":
		return ix.lookupBody(path, nameVariants(nameCandidates...))
	default:
		return ix.lookupAny(path, nameVariants(nameCandidates...))
	}
}

func (ix *memberIndex) lookupPath(candidates []string) []string {
	for _, cand := range candidates {
		if vs := ix.pathVals[strings.ToLower(strings.TrimSuffix(cand, "[]"))]; len(vs) > 0 {
			return append([]string(nil), vs...)
		}
	}
	return nil
}

func (ix *memberIndex) lookupBody(path string, candidates []string) []string {
	if ix.bodyValue != nil {
		for _, cand := range candidates {
			if out := lookupNested(ix.bodyValue, cand); len(out) > 0 {
				return out
			}
		}
		if path != "" {
			if out := lookupNested(ix.bodyValue, path); len(out) > 0 {
				return out
			}
		}
	}
	if ix.req.Params != nil {
		if out := lookupNested(ix.req.Params, path); len(out) > 0 {
			return out
		}
		for _, cand := range candidates {
			if out := lookupNested(ix.req.Params, cand); len(out) > 0 {
				return out
			}
		}
	}
	if ix.xmlValue != nil {
		if out := lookupNested(ix.xmlValue, path); len(out) > 0 {
			return out
		}
		for _, cand := range candidates {
			if out := lookupNested(ix.xmlValue, cand); len(out) > 0 {
				return out
			}
		}
	}
	for _, flat := range []map[string][]string{ix.paramsFlat, ix.formFlat, ix.bodyFlat, ix.xmlFlat} {
		if out := flatLookup(flat, path, candidates); len(out) > 0 {
			return out
		}
	}
	return nil
}

func (ix *memberIndex) lookupAny(path string, candidates []string) []string {
	if out := ix.lookupPath(candidates); len(out) > 0 {
		return out
	}
	if out := ix.lookupBody(path, candidates); len(out) > 0 {
		return out
	}
	if out := lookupURLValues(ix.query, candidates); len(out) > 0 {
		return out
	}
	if out := flatLookup(ix.queryFlat, path, candidates); len(out) > 0 {
		return out
	}
	if out := lookupHeader(ix.headers, candidates); len(out) > 0 {
		return out
	}
	return nil
}

// Values extracts the values of a request member path. When loc is non-nil the
// table location constrains the lookup source; when nil all request locations
// are searched.
func (m *Members) Values(path string, loc *data.MemberLocation) []string {
	if m == nil || m.ix == nil {
		return nil
	}
	return dedupeStrings(m.ix.valuesFor(path, loc))
}

// ValuesAny extracts values from any request source.
func (m *Members) ValuesAny(path string) []string {
	return m.Values(path, nil)
}

// Has reports whether a member path resolves to at least one value.
func (m *Members) Has(path string, loc *data.MemberLocation) bool {
	return len(m.Values(path, loc)) > 0
}

// HasAny reports whether any of the member paths resolve.
func (m *Members) HasAny(paths ...string) bool {
	for _, p := range paths {
		if len(m.ValuesAny(p)) > 0 {
			return true
		}
	}
	return false
}

// Members is the prepared member view for a request.
type Members struct {
	ix *memberIndex
}

func newMembers(req Request) *Members {
	return &Members{ix: newMemberIndex(req)}
}

func dedupeStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

// RawParams exposes the decoded string parameters for service hooks that need
// a scalar lookup. It intentionally does not mutate the request.
func (m *Members) RawParams() map[string]any {
	if m == nil || m.ix == nil {
		return nil
	}
	return m.ix.req.Params
}

// RawQuery exposes query values for service hooks.
func (m *Members) RawQuery() url.Values {
	if m == nil || m.ix == nil {
		return nil
	}
	return m.ix.query
}

// RawHeaders exposes request headers for service hooks.
func (m *Members) RawHeaders() http.Header {
	if m == nil || m.ix == nil {
		return nil
	}
	return m.ix.headers
}

// PathParams exposes REST route path parameters for service hooks.
func (m *Members) PathParams() map[string]string {
	out := map[string]string{}
	if m == nil || m.ix == nil {
		return out
	}
	for k, vs := range m.ix.pathVals {
		if len(vs) > 0 {
			out[k] = vs[0]
		}
	}
	return out
}

// LookupAny is a helper for service hooks.
func (m *Members) LookupAny(path string) []string {
	return m.ValuesAny(path)
}
