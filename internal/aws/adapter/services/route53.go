package services

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
)

// Route53Codec handles the Route53 REST/XML protocol.
// Requests: REST paths like /2013-04-01/hostedzone
// Responses: XML bodies
type Route53Codec struct{}

var _ adapter.Codec = (*Route53Codec)(nil)

func (c *Route53Codec) ServiceName() string { return "route53" }

func (c *Route53Codec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	action, params := route53ActionFromRequest(r, body)
	if action == "" {
		return nil, fmt.Errorf("unrecognised Route53 request: %s %s", r.Method, r.URL.Path)
	}
	return &model.NormalizedRequest{
		Service: "route53",
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func (c *Route53Codec) Encode(_ *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/xml")
	body := buildRoute53XML(resp.Data)
	return resp.HTTPStatus, h, []byte(body)
}

func (c *Route53Codec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/xml")
	body := fmt.Sprintf(
		`<?xml version="1.0" encoding="UTF-8"?>`+
			`<ErrorResponse xmlns="https://route53.amazonaws.com/doc/2013-04-01/">`+
			`<Error><Type>Sender</Type><Code>%s</Code><Message>%s</Message></Error>`+
			`</ErrorResponse>`,
		xmlEscape(perr.Code), xmlEscape(perr.Message),
	)
	return perr.HTTPStatus, h, []byte(body)
}

// route53ActionFromRequest maps REST method + path to an action name and extracts params.
//
// /2013-04-01/hostedzone                        POST → CreateHostedZone  GET → ListHostedZones
// /2013-04-01/hostedzone/{id}                   GET  → GetHostedZone     DELETE → DeleteHostedZone
// /2013-04-01/hostedzone/{id}/rrset             POST → ChangeResourceRecordSets  GET → ListResourceRecordSets
// /2013-04-01/healthcheck                       POST → CreateHealthCheck  GET → ListHealthChecks
// /2013-04-01/healthcheck/{id}                  GET  → GetHealthCheck    DELETE → DeleteHealthCheck
func route53ActionFromRequest(r *http.Request, body []byte) (string, map[string]any) {
	path := strings.TrimPrefix(r.URL.Path, "/2013-04-01")
	path = strings.TrimSuffix(path, "/")
	method := r.Method
	params := map[string]any{}

	switch {
	// Hosted Zones
	case path == "/hostedzone" && method == "POST":
		parseXMLBody(body, params)
		return "CreateHostedZone", params
	case path == "/hostedzone" && method == "GET":
		if v := r.URL.Query().Get("maxitems"); v != "" {
			params["MaxItems"] = v
		}
		if v := r.URL.Query().Get("marker"); v != "" {
			params["Marker"] = v
		}
		return "ListHostedZones", params
	case strings.HasPrefix(path, "/hostedzone/") && !strings.Contains(path[len("/hostedzone/"):], "/"):
		id := strings.TrimPrefix(path, "/hostedzone/")
		params["Id"] = id
		if method == "GET" {
			return "GetHostedZone", params
		}
		if method == "DELETE" {
			return "DeleteHostedZone", params
		}
		if method == "POST" {
			parseXMLBody(body, params)
			return "UpdateHostedZoneComment", params
		}
	case strings.HasSuffix(path, "/rrset"):
		parts := strings.Split(path, "/")
		// /hostedzone/{id}/rrset
		if len(parts) >= 3 {
			params["HostedZoneId"] = parts[2]
		}
		if method == "POST" {
			parseChangeBatchBody(body, params)
			return "ChangeResourceRecordSets", params
		}
		if method == "GET" {
			if v := r.URL.Query().Get("name"); v != "" {
				params["StartRecordName"] = v
			}
			if v := r.URL.Query().Get("type"); v != "" {
				params["StartRecordType"] = v
			}
			if v := r.URL.Query().Get("maxitems"); v != "" {
				params["MaxItems"] = v
			}
			return "ListResourceRecordSets", params
		}
	// Health Checks
	case path == "/healthcheck" && method == "POST":
		parseXMLBody(body, params)
		return "CreateHealthCheck", params
	case path == "/healthcheck" && method == "GET":
		return "ListHealthChecks", params
	case strings.HasPrefix(path, "/healthcheck/") && !strings.Contains(path[len("/healthcheck/"):], "/"):
		id := strings.TrimPrefix(path, "/healthcheck/")
		params["Id"] = id
		if method == "GET" {
			return "GetHealthCheck", params
		}
		if method == "DELETE" {
			return "DeleteHealthCheck", params
		}
		if method == "POST" {
			parseXMLBody(body, params)
			return "UpdateHealthCheck", params
		}
	// Change info
	case strings.HasPrefix(path, "/change/"):
		id := strings.TrimPrefix(path, "/change/")
		params["Id"] = id
		return "GetChange", params
	// ListHostedZonesByVPC
	case path == "/hostedzonesbyvpc" && method == "GET":
		if v := r.URL.Query().Get("vpcid"); v != "" {
			params["VPCId"] = v
		}
		if v := r.URL.Query().Get("vpcregion"); v != "" {
			params["VPCRegion"] = v
		}
		if v := r.URL.Query().Get("maxitems"); v != "" {
			params["MaxItems"] = v
		}
		if v := r.URL.Query().Get("nexttoken"); v != "" {
			params["NextToken"] = v
		}
		return "ListHostedZonesByVPC", params
	// ListHostedZonesByName
	case path == "/hostedzonesbyname" && method == "GET":
		if v := r.URL.Query().Get("dnsname"); v != "" {
			params["DNSName"] = v
		}
		return "ListHostedZonesByName", params
	// Reusable delegation sets
	case path == "/delegationset" && method == "POST":
		parseXMLBody(body, params)
		return "CreateReusableDelegationSet", params
	case path == "/delegationset" && method == "GET":
		return "ListReusableDelegationSets", params
	case strings.HasPrefix(path, "/delegationset/") && !strings.Contains(path[len("/delegationset/"):], "/"):
		id := strings.TrimPrefix(path, "/delegationset/")
		params["Id"] = id
		if method == "GET" {
			return "GetReusableDelegationSet", params
		}
		if method == "DELETE" {
			return "DeleteReusableDelegationSet", params
		}
	// UpdateHostedZoneComment — POST /2013-04-01/hostedzone/{id}
	// (same prefix as GetHostedZone/DeleteHostedZone, routed by POST method)
	case strings.HasPrefix(path, "/hostedzone/") && !strings.Contains(path[len("/hostedzone/"):], "/") && method == "POST":
		id := strings.TrimPrefix(path, "/hostedzone/")
		params["Id"] = id
		parseXMLBody(body, params)
		return "UpdateHostedZoneComment", params
	// VPC association/disassociation — /2013-04-01/hostedzone/{id}/associatevpc|disassociatevpc
	case strings.HasSuffix(path, "/associatevpc") && method == "POST":
		parts := strings.Split(path, "/")
		if len(parts) >= 3 {
			params["HostedZoneId"] = parts[2]
		}
		parseXMLBody(body, params)
		return "AssociateVPCWithHostedZone", params
	case strings.HasSuffix(path, "/disassociatevpc") && method == "POST":
		parts := strings.Split(path, "/")
		if len(parts) >= 3 {
			params["HostedZoneId"] = parts[2]
		}
		parseXMLBody(body, params)
		return "DisassociateVPCFromHostedZone", params
	// Tags — /tags/{resourcetype}/{id}
	case strings.HasPrefix(path, "/tags/"):
		rest := strings.TrimPrefix(path, "/tags/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 {
			params["ResourceType"] = parts[0]
			params["ResourceId"] = parts[1]
		}
		if method == "POST" {
			parseR53TagsBody(body, params)
			return "ChangeTagsForResource", params
		}
		if method == "GET" {
			return "ListTagsForResource", params
		}
	}
	return "", nil
}

// parseR53TagsBody parses the ChangeTagsForResource XML body into structured params.
// It produces params["AddTags"] = []any{{"Key":k,"Value":v},...}
// and params["RemoveTagKeys"] = []any{"key1",...}.
func parseR53TagsBody(body []byte, params map[string]any) {
	if len(body) == 0 {
		return
	}
	dec := xml.NewDecoder(strings.NewReader(string(body)))
	var stack []string
	var curKey, curVal string
	var addTags []any
	var removeKeys []any
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			break
		}
		switch t := tok.(type) {
		case xml.StartElement:
			stack = append(stack, t.Name.Local)
			if t.Name.Local == "Tag" {
				curKey = ""
				curVal = ""
			}
		case xml.CharData:
			text := strings.TrimSpace(string(t))
			if len(stack) == 0 {
				break
			}
			top := stack[len(stack)-1]
			parent := ""
			if len(stack) >= 2 {
				parent = stack[len(stack)-2]
			}
			if top == "Key" && parent == "Tag" {
				curKey = text
			} else if top == "Value" && parent == "Tag" {
				curVal = text
			} else if top == "Key" && parent == "RemoveTagKeys" {
				removeKeys = append(removeKeys, text)
			}
		case xml.EndElement:
			if len(stack) == 0 {
				break
			}
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if top == "Tag" && curKey != "" {
				addTags = append(addTags, map[string]any{"Key": curKey, "Value": curVal})
				curKey = ""
				curVal = ""
			}
		}
	}
	if len(addTags) > 0 {
		params["AddTags"] = addTags
	}
	if len(removeKeys) > 0 {
		params["RemoveTagKeys"] = removeKeys
	}
}

// parseXMLBody does a best-effort parse of the XML request body into the params map.
func parseXMLBody(body []byte, params map[string]any) {
	if len(body) == 0 {
		return
	}
	dec := xml.NewDecoder(strings.NewReader(string(body)))
	var stack []string
	var current string
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			break
		}
		switch t := tok.(type) {
		case xml.StartElement:
			stack = append(stack, t.Name.Local)
			current = ""
		case xml.CharData:
			current = strings.TrimSpace(string(t))
		case xml.EndElement:
			if len(stack) > 0 {
				key := stack[len(stack)-1]
				if current != "" {
					params[key] = current
				}
				stack = stack[:len(stack)-1]
				current = ""
			}
		}
	}
}

// parseChangeBatchBody parses a ChangeResourceRecordSets XML body into a typed
// Changes slice so the provider can iterate over each change independently.
func parseChangeBatchBody(body []byte, params map[string]any) {
	if len(body) == 0 {
		return
	}
	type xmlResourceRecord struct {
		Value string `xml:"Value"`
	}
	type xmlResourceRecordSet struct {
		Name            string              `xml:"Name"`
		Type            string              `xml:"Type"`
		TTL             string              `xml:"TTL"`
		ResourceRecords []xmlResourceRecord `xml:"ResourceRecords>ResourceRecord"`
	}
	type xmlChange struct {
		Action            string               `xml:"Action"`
		ResourceRecordSet xmlResourceRecordSet `xml:"ResourceRecordSet"`
	}
	type xmlChangeBatch struct {
		Changes []xmlChange `xml:"ChangeBatch>Changes>Change"`
	}
	var batch xmlChangeBatch
	if err := xml.Unmarshal(body, &batch); err != nil || len(batch.Changes) == 0 {
		// Fall back to flat parse so non-ChangeBatch bodies still work.
		parseXMLBody(body, params)
		return
	}
	changes := make([]map[string]any, 0, len(batch.Changes))
	for _, c := range batch.Changes {
		records := make([]string, 0, len(c.ResourceRecordSet.ResourceRecords))
		for _, r := range c.ResourceRecordSet.ResourceRecords {
			records = append(records, r.Value)
		}
		changes = append(changes, map[string]any{
			"Action":  c.Action,
			"Name":    c.ResourceRecordSet.Name,
			"Type":    c.ResourceRecordSet.Type,
			"TTL":     c.ResourceRecordSet.TTL,
			"Records": records,
		})
	}
	params["Changes"] = changes
}

// buildRoute53XML serialises the provider response data as Route53 XML.
func buildRoute53XML(data map[string]any) string {
	if data == nil {
		return `<?xml version="1.0" encoding="UTF-8"?><Response/>`
	}
	ns := `xmlns="https://route53.amazonaws.com/doc/2013-04-01/"`

	if _, ok := data["UpdateHostedZoneCommentResponse"]; ok {
		if hz, ok := data["HostedZone"]; ok {
			return `<?xml version="1.0" encoding="UTF-8"?>` +
				`<UpdateHostedZoneCommentResponse ` + ns + `>` + encodeHostedZone(hz) +
				`</UpdateHostedZoneCommentResponse>`
		}
	}
	if hz, ok := data["HostedZone"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<GetHostedZoneResponse ` + ns + `>`)
		sb.WriteString(encodeHostedZone(hz))
		if ds, ok := data["DelegationSet"]; ok {
			sb.WriteString(encodeDelegationSet(ds))
		}
		sb.WriteString(encodeVPCs(data["VPCs"]))
		sb.WriteString(`</GetHostedZoneResponse>`)
		return sb.String()
	}
	if _, ok := data["CreateHostedZoneResponse"]; ok {
		inner := encodeHostedZone(data["HostedZoneCreated"])
		loc := str(data["Location"])
		changeID := str(data["ChangeId"])
		if changeID == "" {
			changeID = "C1"
		}
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<CreateHostedZoneResponse ` + ns + `>`)
		sb.WriteString(inner)
		sb.WriteString(`<ChangeInfo><Id>/change/` + xmlEscape(changeID) + `</Id><Status>INSYNC</Status></ChangeInfo>`)
		if ds, ok := data["DelegationSet"]; ok {
			sb.WriteString(encodeDelegationSet(ds))
		}
		if vpc, ok := data["VPC"]; ok {
			sb.WriteString(encodeVPC(vpc))
		}
		sb.WriteString(encodeVPCs(data["VPCs"]))
		sb.WriteString(`<Location>` + xmlEscape(loc) + `</Location>`)
		sb.WriteString(`</CreateHostedZoneResponse>`)
		return sb.String()
	}
	if summaries, ok := data["HostedZoneSummaries"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<ListHostedZonesByVPCResponse ` + ns + `>`)
		sb.WriteString(`<HostedZoneSummaries>`)
		if rows, ok := summaries.([]map[string]any); ok {
			for _, row := range rows {
				sb.WriteString(`<HostedZoneSummary>`)
				sb.WriteString(xmlTag("HostedZoneId", str(row["HostedZoneId"])))
				sb.WriteString(xmlTag("Name", str(row["Name"])))
				if owner, ok := row["Owner"].(map[string]any); ok {
					sb.WriteString(`<Owner>`)
					if v := str(owner["OwningAccount"]); v != "" {
						sb.WriteString(xmlTag("OwningAccount", v))
					}
					if v := str(owner["OwningService"]); v != "" {
						sb.WriteString(xmlTag("OwningService", v))
					}
					sb.WriteString(`</Owner>`)
				}
				sb.WriteString(`</HostedZoneSummary>`)
			}
		}
		sb.WriteString(`</HostedZoneSummaries>`)
		maxItems := "100"
		if v := str(data["MaxItems"]); v != "" {
			maxItems = v
		}
		sb.WriteString(xmlTag("MaxItems", maxItems))
		if next := str(data["NextToken"]); next != "" {
			sb.WriteString(xmlTag("NextToken", next))
		}
		sb.WriteString(`</ListHostedZonesByVPCResponse>`)
		return sb.String()
	}
	if list, ok := data["HostedZones"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<ListHostedZonesResponse ` + ns + `>`)
		sb.WriteString(`<HostedZones>`)
		if zones, ok := list.([]map[string]any); ok {
			for _, z := range zones {
				sb.WriteString(encodeHostedZone(z))
			}
		}
		sb.WriteString(`</HostedZones>`)
		if nextMarker, ok := data["NextMarker"].(string); ok && nextMarker != "" {
			sb.WriteString(`<IsTruncated>true</IsTruncated>`)
			sb.WriteString(xmlTag("NextMarker", nextMarker))
		} else {
			sb.WriteString(`<IsTruncated>false</IsTruncated>`)
		}
		sb.WriteString(`<MaxItems>100</MaxItems>`)
		sb.WriteString(`</ListHostedZonesResponse>`)
		return sb.String()
	}
	if rrsets, ok := data["ResourceRecordSets"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<ListResourceRecordSetsResponse ` + ns + `>`)
		sb.WriteString(`<ResourceRecordSets>`)
		if sets, ok := rrsets.([]map[string]any); ok {
			for _, rr := range sets {
				sb.WriteString(encodeRRSet(rr))
			}
		}
		sb.WriteString(`</ResourceRecordSets>`)
		sb.WriteString(`<IsTruncated>false</IsTruncated>`)
		sb.WriteString(`<MaxRRSets>300</MaxRRSets>`)
		sb.WriteString(`</ListResourceRecordSetsResponse>`)
		return sb.String()
	}
	if _, ok := data["DeleteHostedZoneResponse"]; ok {
		changeID := str(data["ChangeId"])
		if changeID == "" {
			changeID = "C1"
		}
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<DeleteHostedZoneResponse ` + ns + `>` +
			`<ChangeInfo><Id>/change/` + xmlEscape(changeID) + `</Id><Status>INSYNC</Status><SubmittedAt>` +
			xmlEscape(str(data["SubmittedAt"])) + `</SubmittedAt></ChangeInfo>` +
			`</DeleteHostedZoneResponse>`
	}
	if ci, ok := data["ChangeInfo"]; ok {
		// If ChangeInfo is a nested map, it's a VPC association response.
		if ciMap, ok := ci.(map[string]any); ok {
			ciID, _ := ciMap["Id"].(string)
			status, _ := ciMap["Status"].(string)
			submittedAt, _ := ciMap["SubmittedAt"].(string)
			return `<?xml version="1.0" encoding="UTF-8"?>` +
				`<AssociateVPCWithHostedZoneResponse ` + ns + `>` +
				`<ChangeInfo><Id>` + xmlEscape(ciID) + `</Id><Status>` + xmlEscape(status) +
				`</Status><SubmittedAt>` + xmlEscape(submittedAt) + `</SubmittedAt></ChangeInfo>` +
				`</AssociateVPCWithHostedZoneResponse>`
		}
		// Otherwise it's a sentinel bool from ChangeResourceRecordSets.
		changeID := str(data["ChangeId"])
		if changeID == "" {
			changeID = "C1"
		}
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<ChangeResourceRecordSetsResponse ` + ns + `>` +
			`<ChangeInfo><Id>/change/` + xmlEscape(changeID) + `</Id><Status>INSYNC</Status><SubmittedAt>` +
			xmlEscape(str(data["SubmittedAt"])) + `</SubmittedAt></ChangeInfo>` +
			`</ChangeResourceRecordSetsResponse>`
	}
	if hc, ok := data["HealthCheck"]; ok {
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<CreateHealthCheckResponse ` + ns + `>` +
			encodeHealthCheck(hc) +
			`</CreateHealthCheckResponse>`
	}
	if list, ok := data["HealthChecks"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<ListHealthChecksResponse ` + ns + `>`)
		sb.WriteString(`<HealthChecks>`)
		if hcs, ok := list.([]map[string]any); ok {
			for _, hc := range hcs {
				sb.WriteString(encodeHealthCheck(hc))
			}
		}
		sb.WriteString(`</HealthChecks>`)
		sb.WriteString(`<IsTruncated>false</IsTruncated>`)
		sb.WriteString(`</ListHealthChecksResponse>`)
		return sb.String()
	}
	// GetChange
	if status, ok := data["Status"]; ok {
		changeID := str(data["ChangeId"])
		if changeID == "" {
			changeID = "C1"
		}
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<GetChangeResponse ` + ns + `>` +
			`<ChangeInfo><Id>/change/` + xmlEscape(changeID) + `</Id><Status>` + xmlEscape(str(status)) + `</Status></ChangeInfo>` +
			`</GetChangeResponse>`
	}
	// DelegationSet operations
	if ds, ok := data["DelegationSet"]; ok {
		inner := encodeDelegationSet(ds)
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<GetReusableDelegationSetResponse ` + ns + `>` + inner + `</GetReusableDelegationSetResponse>`
	}
	if sets, ok := data["DelegationSets"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<ListReusableDelegationSetsResponse ` + ns + `>`)
		sb.WriteString(`<DelegationSets>`)
		if items, ok := sets.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDelegationSet(item))
			}
		}
		sb.WriteString(`</DelegationSets>`)
		sb.WriteString(`<IsTruncated>false</IsTruncated>`)
		sb.WriteString(`</ListReusableDelegationSetsResponse>`)
		return sb.String()
	}
	// ChangeTagsForResource — no body needed
	if _, ok := data["ChangeTagsForResourceResponse"]; ok {
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<ChangeTagsForResourceResponse ` + ns + `></ChangeTagsForResourceResponse>`
	}
	// ListTagsForResource
	if rts, ok := data["ResourceTagSet"]; ok {
		inner := encodeR53TagSet(rts)
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<ListTagsForResourceResponse ` + ns + `>` +
			`<ResourceTagSet>` + inner + `</ResourceTagSet>` +
			`</ListTagsForResourceResponse>`
	}
	// ListTagsForResources
	if sets, ok := data["ResourceTagSets"]; ok {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
		sb.WriteString(`<ListTagsForResourcesResponse ` + ns + `>`)
		sb.WriteString(`<ResourceTagSets>`)
		if items, ok := sets.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(`<ResourceTagSet>`)
				sb.WriteString(encodeR53TagSet(item))
				sb.WriteString(`</ResourceTagSet>`)
			}
		}
		sb.WriteString(`</ResourceTagSets>`)
		sb.WriteString(`</ListTagsForResourcesResponse>`)
		return sb.String()
	}
	return `<?xml version="1.0" encoding="UTF-8"?><Response/>`
}

func encodeR53TagSet(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(xmlTag("ResourceType", str(m["ResourceType"])))
	sb.WriteString(xmlTag("ResourceId", str(m["ResourceId"])))
	sb.WriteString(`<Tags>`)
	if tags, ok := m["Tags"].([]map[string]any); ok {
		for _, t := range tags {
			sb.WriteString(`<Tag>`)
			sb.WriteString(xmlTag("Key", str(t["Key"])))
			sb.WriteString(xmlTag("Value", str(t["Value"])))
			sb.WriteString(`</Tag>`)
		}
	}
	sb.WriteString(`</Tags>`)
	return sb.String()
}

func encodeHostedZone(v any) string {
	hz, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	return `<HostedZone>` +
		xmlTag("Id", str(hz["Id"])) +
		xmlTag("Name", str(hz["Name"])) +
		`<Config>` + xmlTag("Comment", str(hz["Comment"])) + xmlTag("PrivateZone", str(hz["PrivateZone"])) + `</Config>` +
		`<ResourceRecordSetCount>` + str(hz["ResourceRecordSetCount"]) + `</ResourceRecordSetCount>` +
		`</HostedZone>`
}

func encodeRRSet(rr map[string]any) string {
	var sb strings.Builder
	sb.WriteString(`<ResourceRecordSet>`)
	sb.WriteString(xmlTag("Name", str(rr["Name"])))
	sb.WriteString(xmlTag("Type", str(rr["Type"])))
	sb.WriteString(xmlTag("TTL", str(rr["TTL"])))
	if records, ok := rr["ResourceRecords"].([]string); ok {
		sb.WriteString(`<ResourceRecords>`)
		for _, r := range records {
			sb.WriteString(`<ResourceRecord>` + xmlTag("Value", r) + `</ResourceRecord>`)
		}
		sb.WriteString(`</ResourceRecords>`)
	}
	sb.WriteString(`</ResourceRecordSet>`)
	return sb.String()
}

func encodeHealthCheck(v any) string {
	hc, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	return `<HealthCheck>` +
		xmlTag("Id", str(hc["Id"])) +
		`<HealthCheckConfig>` +
		xmlTag("Type", str(hc["Type"])) +
		xmlTag("FullyQualifiedDomainName", str(hc["FullyQualifiedDomainName"])) +
		xmlTag("Port", str(hc["Port"])) +
		`</HealthCheckConfig>` +
		`<HealthCheckVersion>1</HealthCheckVersion>` +
		`</HealthCheck>`
}

func encodeVPC(v any) string {
	vpc, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	return `<VPC>` +
		xmlTag("VPCRegion", str(vpc["VPCRegion"])) +
		xmlTag("VPCId", str(vpc["VPCId"])) +
		`</VPC>`
}

func encodeVPCs(v any) string {
	vpcs, ok := v.([]map[string]any)
	if !ok || len(vpcs) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<VPCs>`)
	for _, vpc := range vpcs {
		sb.WriteString(encodeVPC(vpc))
	}
	sb.WriteString(`</VPCs>`)
	return sb.String()
}

func encodeDelegationSet(v any) string {
	ds, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DelegationSet>`)
	sb.WriteString(xmlTag("Id", str(ds["Id"])))
	sb.WriteString(xmlTag("CallerReference", str(ds["CallerReference"])))
	sb.WriteString(`<NameServers>`)
	if nsList, ok := ds["NameServers"].([]string); ok {
		for _, ns := range nsList {
			sb.WriteString(xmlTag("NameServer", ns))
		}
	}
	sb.WriteString(`</NameServers>`)
	sb.WriteString(`</DelegationSet>`)
	return sb.String()
}
