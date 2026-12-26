package compute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// sgRule is the durable representation of one security group rule. A rule
// carries exactly one target (CIDR, prefix list, or referenced group), matching
// the EC2 SecurityGroupRule resource.
type sgRule struct {
	SecurityGroupRuleId string `json:"SecurityGroupRuleId"`
	IsEgress            bool   `json:"IsEgress"`
	IpProtocol          string `json:"IpProtocol"`
	FromPort            string `json:"FromPort,omitempty"`
	ToPort              string `json:"ToPort,omitempty"`
	CidrIpv4            string `json:"CidrIpv4,omitempty"`
	CidrIpv6            string `json:"CidrIpv6,omitempty"`
	PrefixListId        string `json:"PrefixListId,omitempty"`
	ReferencedGroupId   string `json:"ReferencedGroupId,omitempty"`
	ReferencedUserId    string `json:"ReferencedUserId,omitempty"`
	ReferencedVpcId     string `json:"ReferencedVpcId,omitempty"`
	ReferencedPeering   string `json:"ReferencedPeeringStatus,omitempty"`
	ReferencedPeerConn  string `json:"ReferencedVpcPeeringConnectionId,omitempty"`
	Description         string `json:"Description,omitempty"`
}

// sgRuleMatcher describes a revoke request. Empty target slices mean "match by
// protocol and ports only", which preserves the CLI's port-only revoke form.
type sgRuleMatcher struct {
	IpProtocol string
	FromPort   string
	ToPort     string
	CidrIpv4   []string
	CidrIpv6   []string
	Prefixes   []string
	Groups     []string
}

func legacySGRuleID(groupID string, egress bool, index int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%t|%d", groupID, egress, index)))
	return "sgr-" + hex.EncodeToString(sum[:4])
}

func normalizeRulePorts(r *sgRule) {
	if r.IpProtocol == "-1" {
		r.FromPort = "-1"
		r.ToPort = "-1"
	}
}

// normalizeSGRules migrates the pre-rule-ID IngressRules/EgressRules form into
// individual rules. IDs are deterministic so repeated reads of old state are
// stable even before the next write persists the migrated form.
func normalizeSGRules(sg *securityGroup) {
	if len(sg.Rules) > 0 {
		for i := range sg.Rules {
			normalizeRulePorts(&sg.Rules[i])
		}
		sg.IngressRules = nil
		sg.EgressRules = nil
		return
	}
	idx := 0
	add := func(permissions []map[string]any, egress bool) {
		for _, p := range permissions {
			proto := strParam(p, "IpProtocol")
			from := strParam(p, "FromPort")
			to := strParam(p, "ToPort")
			if proto == "-1" {
				if from == "" {
					from = "-1"
				}
				if to == "" {
					to = "-1"
				}
			}
			created := 0
			for _, rng := range sgMapSlice(p["IpRanges"]) {
				cidr := strParam(rng, "CidrIp")
				if cidr == "" {
					continue
				}
				sg.Rules = append(sg.Rules, sgRule{
					SecurityGroupRuleId: legacySGRuleID(sg.GroupId, egress, idx),
					IsEgress:            egress,
					IpProtocol:          proto,
					FromPort:            from,
					ToPort:              to,
					CidrIpv4:            cidr,
					Description:         strParam(rng, "Description"),
				})
				idx++
				created++
			}
			for _, rng := range sgMapSlice(p["Ipv6Ranges"]) {
				cidr := strParam(rng, "CidrIpv6")
				if cidr == "" {
					continue
				}
				sg.Rules = append(sg.Rules, sgRule{
					SecurityGroupRuleId: legacySGRuleID(sg.GroupId, egress, idx),
					IsEgress:            egress,
					IpProtocol:          proto,
					FromPort:            from,
					ToPort:              to,
					CidrIpv6:            cidr,
					Description:         strParam(rng, "Description"),
				})
				idx++
				created++
			}
			for _, pl := range sgMapSlice(p["PrefixListIds"]) {
				id := strParam(pl, "PrefixListId")
				if id == "" {
					continue
				}
				sg.Rules = append(sg.Rules, sgRule{
					SecurityGroupRuleId: legacySGRuleID(sg.GroupId, egress, idx),
					IsEgress:            egress,
					IpProtocol:          proto,
					FromPort:            from,
					ToPort:              to,
					PrefixListId:        id,
					Description:         strParam(pl, "Description"),
				})
				idx++
				created++
			}
			for _, g := range sgMapSlice(p["UserIdGroupPairs"]) {
				groupID := strParam(g, "GroupId")
				userID := strParam(g, "UserId")
				if groupID == "" && userID == "" {
					continue
				}
				sg.Rules = append(sg.Rules, sgRule{
					SecurityGroupRuleId: legacySGRuleID(sg.GroupId, egress, idx),
					IsEgress:            egress,
					IpProtocol:          proto,
					FromPort:            from,
					ToPort:              to,
					ReferencedGroupId:   groupID,
					ReferencedUserId:    userID,
					ReferencedVpcId:     strParam(g, "VpcId"),
					ReferencedPeering:   strParam(g, "PeeringStatus"),
					ReferencedPeerConn:  strParam(g, "VpcPeeringConnectionId"),
					Description:         strParam(g, "Description"),
				})
				idx++
				created++
			}
			if created == 0 {
				sg.Rules = append(sg.Rules, sgRule{
					SecurityGroupRuleId: legacySGRuleID(sg.GroupId, egress, idx),
					IsEgress:            egress,
					IpProtocol:          proto,
					FromPort:            from,
					ToPort:              to,
				})
				idx++
			}
		}
	}
	add(sg.IngressRules, false)
	add(sg.EgressRules, true)
	sg.IngressRules = nil
	sg.EgressRules = nil
}

func sgMapSlice(v any) []map[string]any {
	switch items := v.(type) {
	case []map[string]any:
		return items
	case []any:
		out := make([]map[string]any, 0, len(items))
		for _, item := range items {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

func appendSGTarget(p map[string]any, key string, target map[string]any) {
	list, _ := p[key].([]map[string]any)
	p[key] = append(list, target)
}

// permissionsFromRules regroups individual rules into the IpPermission shape
// DescribeSecurityGroups returns.
func permissionsFromRules(rules []sgRule, egress bool) []map[string]any {
	order := []string{}
	byKey := map[string]map[string]any{}
	for _, r := range rules {
		if r.IsEgress != egress {
			continue
		}
		proto := strings.ToLower(r.IpProtocol)
		key := proto + "|" + r.FromPort + "|" + r.ToPort
		p := byKey[key]
		if p == nil {
			p = map[string]any{"IpProtocol": r.IpProtocol}
			if proto != "-1" {
				if r.FromPort != "" {
					p["FromPort"] = r.FromPort
				}
				if r.ToPort != "" {
					p["ToPort"] = r.ToPort
				}
			}
			byKey[key] = p
			order = append(order, key)
		}
		switch {
		case r.CidrIpv4 != "":
			target := map[string]any{"CidrIp": r.CidrIpv4}
			if r.Description != "" {
				target["Description"] = r.Description
			}
			appendSGTarget(p, "IpRanges", target)
		case r.CidrIpv6 != "":
			target := map[string]any{"CidrIpv6": r.CidrIpv6}
			if r.Description != "" {
				target["Description"] = r.Description
			}
			appendSGTarget(p, "Ipv6Ranges", target)
		case r.PrefixListId != "":
			target := map[string]any{"PrefixListId": r.PrefixListId}
			if r.Description != "" {
				target["Description"] = r.Description
			}
			appendSGTarget(p, "PrefixListIds", target)
		case r.ReferencedGroupId != "" || r.ReferencedUserId != "":
			target := map[string]any{}
			if r.ReferencedUserId != "" {
				target["UserId"] = r.ReferencedUserId
			}
			if r.ReferencedGroupId != "" {
				target["GroupId"] = r.ReferencedGroupId
			}
			if r.ReferencedVpcId != "" {
				target["VpcId"] = r.ReferencedVpcId
			}
			if r.ReferencedPeering != "" {
				target["PeeringStatus"] = r.ReferencedPeering
			}
			if r.ReferencedPeerConn != "" {
				target["VpcPeeringConnectionId"] = r.ReferencedPeerConn
			}
			if r.Description != "" {
				target["Description"] = r.Description
			}
			appendSGTarget(p, "UserIdGroupPairs", target)
		}
	}
	out := make([]map[string]any, 0, len(order))
	for _, key := range order {
		out = append(out, byKey[key])
	}
	return out
}

func newSGRule(proto, from, to string, egress bool) sgRule {
	if proto == "-1" {
		from = "-1"
		to = "-1"
	}
	return sgRule{
		SecurityGroupRuleId: newID("sgr"),
		IsEgress:            egress,
		IpProtocol:          proto,
		FromPort:            from,
		ToPort:              to,
	}
}

// parseSGRuleConfig reads IpPermissions.N.* into individual rules. It also
// accepts the older single-rule Authorize form (IpProtocol/CidrIp/...).
func parseSGRuleConfig(params map[string]any, egress bool) []sgRule {
	var out []sgRule
	for i := 1; ; i++ {
		proto, ok := params[fmt.Sprintf("IpPermissions.%d.IpProtocol", i)].(string)
		if !ok || proto == "" {
			break
		}
		from := strParam(params, fmt.Sprintf("IpPermissions.%d.FromPort", i))
		to := strParam(params, fmt.Sprintf("IpPermissions.%d.ToPort", i))
		base := newSGRule(proto, from, to, egress)
		created := 0
		for j := 1; ; j++ {
			cidr, ok := params[fmt.Sprintf("IpPermissions.%d.IpRanges.%d.CidrIp", i, j)].(string)
			if !ok || cidr == "" {
				break
			}
			r := base
			r.CidrIpv4 = cidr
			r.Description = strParam(params, fmt.Sprintf("IpPermissions.%d.IpRanges.%d.Description", i, j))
			out = append(out, r)
			created++
		}
		for j := 1; ; j++ {
			cidr, ok := params[fmt.Sprintf("IpPermissions.%d.Ipv6Ranges.%d.CidrIpv6", i, j)].(string)
			if !ok || cidr == "" {
				break
			}
			r := base
			r.CidrIpv6 = cidr
			r.Description = strParam(params, fmt.Sprintf("IpPermissions.%d.Ipv6Ranges.%d.Description", i, j))
			out = append(out, r)
			created++
		}
		for j := 1; ; j++ {
			pl, ok := params[fmt.Sprintf("IpPermissions.%d.PrefixListIds.%d.PrefixListId", i, j)].(string)
			if !ok || pl == "" {
				break
			}
			r := base
			r.PrefixListId = pl
			r.Description = strParam(params, fmt.Sprintf("IpPermissions.%d.PrefixListIds.%d.Description", i, j))
			out = append(out, r)
			created++
		}
		// EC2's Query protocol serializes UserIdGroupPairs as `Groups.N` on
		// the wire (the AWS CLI and SDKs send Groups.1.GroupId), while the JSON
		// form and older clients use UserIdGroupPairs.N. Accept both.
		for _, groupKey := range []string{"UserIdGroupPairs", "Groups"} {
			for j := 1; ; j++ {
				prefix := fmt.Sprintf("IpPermissions.%d.%s.%d.", i, groupKey, j)
				groupID := strParam(params, prefix+"GroupId")
				userID := strParam(params, prefix+"UserId")
				if groupID == "" && userID == "" {
					break
				}
				r := base
				r.ReferencedGroupId = groupID
				r.ReferencedUserId = userID
				r.ReferencedVpcId = strParam(params, prefix+"VpcId")
				r.ReferencedPeering = strParam(params, prefix+"PeeringStatus")
				r.ReferencedPeerConn = strParam(params, prefix+"VpcPeeringConnectionId")
				r.Description = strParam(params, prefix+"Description")
				out = append(out, r)
				created++
			}
		}
		if created == 0 {
			out = append(out, base)
		}
	}
	if len(out) == 0 {
		proto := strParam(params, "IpProtocol")
		if proto != "" {
			r := newSGRule(proto, strParam(params, "FromPort"), strParam(params, "ToPort"), egress)
			r.CidrIpv4 = strParam(params, "CidrIp")
			if r.CidrIpv4 == "" {
				r.ReferencedGroupId = strParam(params, "SourceSecurityGroupId")
				r.ReferencedUserId = strParam(params, "SourceSecurityGroupOwnerId")
			}
			out = append(out, r)
		}
	}
	return out
}

func parseSGRuleMatchers(params map[string]any) []sgRuleMatcher {
	var out []sgRuleMatcher
	for i := 1; ; i++ {
		proto, ok := params[fmt.Sprintf("IpPermissions.%d.IpProtocol", i)].(string)
		if !ok || proto == "" {
			break
		}
		m := sgRuleMatcher{
			IpProtocol: proto,
			FromPort:   strParam(params, fmt.Sprintf("IpPermissions.%d.FromPort", i)),
			ToPort:     strParam(params, fmt.Sprintf("IpPermissions.%d.ToPort", i)),
		}
		for j := 1; ; j++ {
			cidr, ok := params[fmt.Sprintf("IpPermissions.%d.IpRanges.%d.CidrIp", i, j)].(string)
			if !ok || cidr == "" {
				break
			}
			m.CidrIpv4 = append(m.CidrIpv4, cidr)
		}
		for j := 1; ; j++ {
			cidr, ok := params[fmt.Sprintf("IpPermissions.%d.Ipv6Ranges.%d.CidrIpv6", i, j)].(string)
			if !ok || cidr == "" {
				break
			}
			m.CidrIpv6 = append(m.CidrIpv6, cidr)
		}
		for j := 1; ; j++ {
			pl, ok := params[fmt.Sprintf("IpPermissions.%d.PrefixListIds.%d.PrefixListId", i, j)].(string)
			if !ok || pl == "" {
				break
			}
			m.Prefixes = append(m.Prefixes, pl)
		}
		for _, groupKey := range []string{"UserIdGroupPairs", "Groups"} {
			for j := 1; ; j++ {
				groupID := strParam(params, fmt.Sprintf("IpPermissions.%d.%s.%d.GroupId", i, groupKey, j))
				if groupID == "" {
					break
				}
				m.Groups = append(m.Groups, groupID)
			}
		}
		out = append(out, m)
	}
	if len(out) == 0 {
		proto := strParam(params, "IpProtocol")
		if proto != "" {
			m := sgRuleMatcher{
				IpProtocol: proto,
				FromPort:   strParam(params, "FromPort"),
				ToPort:     strParam(params, "ToPort"),
			}
			if cidr := strParam(params, "CidrIp"); cidr != "" {
				m.CidrIpv4 = append(m.CidrIpv4, cidr)
			}
			if gid := strParam(params, "SourceSecurityGroupId"); gid != "" {
				m.Groups = append(m.Groups, gid)
			}
			out = append(out, m)
		}
	}
	return out
}

func sgPortsEqual(proto, a, b string) bool {
	if proto == "-1" {
		// AWS ignores the port fields when the protocol is "all traffic"; the
		// classic provider sends 0/0 while the rule is stored with -1/-1.
		return true
	}
	return a == b
}

func sgRuleMatchesMatcher(r sgRule, m sgRuleMatcher) bool {
	if strings.ToLower(r.IpProtocol) != strings.ToLower(m.IpProtocol) {
		return false
	}
	if !sgPortsEqual(r.IpProtocol, r.FromPort, m.FromPort) || !sgPortsEqual(r.IpProtocol, r.ToPort, m.ToPort) {
		return false
	}
	hasTargets := len(m.CidrIpv4)+len(m.CidrIpv6)+len(m.Prefixes)+len(m.Groups) > 0
	if !hasTargets {
		return true
	}
	if r.CidrIpv4 != "" && containsStr(m.CidrIpv4, r.CidrIpv4) {
		return true
	}
	if r.CidrIpv6 != "" && containsStr(m.CidrIpv6, r.CidrIpv6) {
		return true
	}
	if r.PrefixListId != "" && containsStr(m.Prefixes, r.PrefixListId) {
		return true
	}
	if r.ReferencedGroupId != "" && containsStr(m.Groups, r.ReferencedGroupId) {
		return true
	}
	return false
}

func removeSGRules(existing []sgRule, matchers []sgRuleMatcher, egress bool) ([]sgRule, []sgRule) {
	remaining := make([]sgRule, 0, len(existing))
	var removed []sgRule
	for _, r := range existing {
		if r.IsEgress != egress {
			remaining = append(remaining, r)
			continue
		}
		drop := false
		for _, m := range matchers {
			if sgRuleMatchesMatcher(r, m) {
				drop = true
				break
			}
		}
		if drop {
			removed = append(removed, r)
		} else {
			remaining = append(remaining, r)
		}
	}
	return remaining, removed
}

func (p *ComputeProvider) loadSecurityGroup(ctx context.Context, account, region, id string) (*securityGroup, error) {
	e, err := p.resources.Get(ctx, account, region, rtSecurityGroup, id)
	if err != nil {
		return nil, err
	}
	var sg securityGroup
	if err := json.Unmarshal(e.Data, &sg); err != nil {
		return nil, err
	}
	normalizeSGRules(&sg)
	return &sg, nil
}

func (p *ComputeProvider) saveSecurityGroup(ctx context.Context, account, region string, sg *securityGroup) error {
	normalizeSGRules(sg)
	sg.IngressRules = nil
	sg.EgressRules = nil
	data, _ := json.Marshal(sg)
	return p.resources.Update(ctx, account, region, store.ResourceEntry{Type: rtSecurityGroup, ID: sg.GroupId, Data: data})
}

func (p *ComputeProvider) defaultVPCID(ctx context.Context, account, region string) string {
	find := func() string {
		entries, _ := p.resources.List(ctx, account, region, rtVpc, "")
		for _, e := range entries {
			var v ec2Vpc
			if json.Unmarshal(e.Data, &v) == nil && v.IsDefault {
				return v.VpcId
			}
		}
		return ""
	}
	if id := find(); id != "" {
		return id
	}
	p.seedDefaultVPC(ctx, account, region)
	return find()
}

func (p *ComputeProvider) sgRuleWire(nr *model.NormalizedRequest, sg *securityGroup, r sgRule, tags map[string]string) map[string]any {
	if tags == nil {
		tags = map[string]string{}
	}
	w := map[string]any{
		"SecurityGroupRuleId":  r.SecurityGroupRuleId,
		"GroupId":              sg.GroupId,
		"GroupOwnerId":         sg.OwnerId,
		"IsEgress":             r.IsEgress,
		"IpProtocol":           r.IpProtocol,
		"FromPort":             r.FromPort,
		"ToPort":               r.ToPort,
		"SecurityGroupRuleArn": nr.ResourceID("security-group-rule", r.SecurityGroupRuleId),
		"Tags":                 tags,
	}
	if r.CidrIpv4 != "" {
		w["CidrIpv4"] = r.CidrIpv4
	}
	if r.CidrIpv6 != "" {
		w["CidrIpv6"] = r.CidrIpv6
	}
	if r.PrefixListId != "" {
		w["PrefixListId"] = r.PrefixListId
	}
	if r.ReferencedGroupId != "" || r.ReferencedUserId != "" {
		info := map[string]any{}
		if r.ReferencedGroupId != "" {
			info["GroupId"] = r.ReferencedGroupId
		}
		if r.ReferencedUserId != "" {
			info["UserId"] = r.ReferencedUserId
		}
		if r.ReferencedVpcId != "" {
			info["VpcId"] = r.ReferencedVpcId
		}
		if r.ReferencedPeering != "" {
			info["PeeringStatus"] = r.ReferencedPeering
		}
		if r.ReferencedPeerConn != "" {
			info["VpcPeeringConnectionId"] = r.ReferencedPeerConn
		}
		w["ReferencedGroupInfo"] = info
	}
	if r.Description != "" {
		w["Description"] = r.Description
	}
	return w
}

func (p *ComputeProvider) addSGRules(ctx context.Context, nr *model.NormalizedRequest, egress bool) (*model.ProviderResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	id := strParam(nr.Params, "GroupId")
	sg, err := p.loadSecurityGroup(ctx, nr.AccountID, nr.Region, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidGroup.NotFound", Message: "security group not found", HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	rules := parseSGRuleConfig(nr.Params, egress)
	for i := range rules {
		if rules[i].ReferencedGroupId == "" {
			continue
		}
		ref, refErr := p.loadSecurityGroup(ctx, nr.AccountID, nr.Region, rules[i].ReferencedGroupId)
		if refErr == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "InvalidGroup.NotFound",
				Message: fmt.Sprintf("The security group '%s' does not exist", rules[i].ReferencedGroupId), HTTPStatus: http.StatusBadRequest}
		}
		if refErr != nil {
			return nil, refErr
		}
		if rules[i].ReferencedUserId == "" {
			rules[i].ReferencedUserId = ref.OwnerId
		}
		if rules[i].ReferencedVpcId == "" {
			rules[i].ReferencedVpcId = ref.VpcId
		}
	}
	tags := extractTagSpecifications(nr.Params)
	wire := make([]map[string]any, 0, len(rules))
	for _, r := range rules {
		sg.Rules = append(sg.Rules, r)
		if len(tags) > 0 {
			saveResourceTags(ctx, p.resources, nr.AccountID, nr.Region, r.SecurityGroupRuleId, tags)
		}
		wire = append(wire, p.sgRuleWire(nr, sg, r, tags))
	}
	if err := p.saveSecurityGroup(ctx, nr.AccountID, nr.Region, sg); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"SecurityGroupRules": wire}), nil
}

func (p *ComputeProvider) revokeSGRules(ctx context.Context, nr *model.NormalizedRequest, egress bool) (*model.ProviderResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	id := strParam(nr.Params, "GroupId")
	sg, err := p.loadSecurityGroup(ctx, nr.AccountID, nr.Region, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidGroup.NotFound", Message: "security group not found", HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	ids := extractIndexedParam(nr.Params, "SecurityGroupRuleId")
	var removed []sgRule
	if len(ids) > 0 {
		for _, ruleID := range ids {
			found := false
			for _, r := range sg.Rules {
				if r.IsEgress == egress && r.SecurityGroupRuleId == ruleID {
					found = true
					break
				}
			}
			if !found {
				return nil, &model.ProviderError{Code: "InvalidPermission.NotFound", Message: "The specified rule does not exist in this security group", HTTPStatus: http.StatusBadRequest}
			}
		}
		remaining := make([]sgRule, 0, len(sg.Rules))
		for _, r := range sg.Rules {
			if r.IsEgress == egress && containsStr(ids, r.SecurityGroupRuleId) {
				removed = append(removed, r)
				continue
			}
			remaining = append(remaining, r)
		}
		sg.Rules = remaining
	} else {
		matchers := parseSGRuleMatchers(nr.Params)
		if len(matchers) == 0 {
			return nil, &model.ProviderError{Code: "InvalidPermission.NotFound", Message: "The specified rule does not exist in this security group", HTTPStatus: http.StatusBadRequest}
		}
		sg.Rules, removed = removeSGRules(sg.Rules, matchers, egress)
		if len(removed) == 0 {
			return nil, &model.ProviderError{Code: "InvalidPermission.NotFound", Message: "The specified rule does not exist in this security group", HTTPStatus: http.StatusBadRequest}
		}
	}
	if err := p.saveSecurityGroup(ctx, nr.AccountID, nr.Region, sg); err != nil {
		return nil, err
	}
	for _, r := range removed {
		_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, r.SecurityGroupRuleId)
	}
	return provider.OK(nil), nil
}

func (p *ComputeProvider) DescribeSecurityGroupRules(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterIds := extractIndexedParam(nr.Params, "SecurityGroupRuleId")
	filterList := parseEC2FilterList(nr.Params)
	if err := validateEC2FilterList(filterList, "group-id", "security-group-rule-id", "tag-key"); err != nil {
		return nil, err
	}
	filters := compileEC2Filters(filterList)
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtSecurityGroup, "")
	if err != nil {
		return nil, err
	}
	rules := []map[string]any{}
	for _, e := range entries {
		var sg securityGroup
		if json.Unmarshal(e.Data, &sg) != nil {
			continue
		}
		normalizeSGRules(&sg)
		for _, r := range sg.Rules {
			if len(filterIds) > 0 && !containsStr(filterIds, r.SecurityGroupRuleId) {
				continue
			}
			tags := loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, r.SecurityGroupRuleId)
			if !matchSGRuleFilters(sg, r, tags, filters) {
				continue
			}
			rules = append(rules, p.sgRuleWire(nr, &sg, r, tags))
		}
	}
	maxResults := 1000
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(rules, maxResults, token, "DescribeSecurityGroupRules")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	data := map[string]any{"SecurityGroupRules": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func matchSGRuleFilters(sg securityGroup, r sgRule, tags map[string]string, filters []ec2FilterMatcher) bool {
	for _, f := range filters {
		if handled, matched := matchEC2TagFilter(tags, f); handled {
			if !matched {
				return false
			}
			continue
		}
		switch f.name {
		case "group-id":
			if !f.matches(sg.GroupId) {
				return false
			}
		case "security-group-rule-id":
			if !f.matches(r.SecurityGroupRuleId) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (p *ComputeProvider) applySGRuleDescription(sg *securityGroup, ruleID, description string, egress *bool) bool {
	for i := range sg.Rules {
		if sg.Rules[i].SecurityGroupRuleId != ruleID {
			continue
		}
		if egress != nil && sg.Rules[i].IsEgress != *egress {
			continue
		}
		sg.Rules[i].Description = description
		return true
	}
	return false
}

func (p *ComputeProvider) ModifySecurityGroupRules(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	sg, err := p.loadSecurityGroup(ctx, nr.AccountID, nr.Region, strParam(nr.Params, "GroupId"))
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidGroup.NotFound", Message: "security group not found", HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	applied := 0
	for i := 1; ; i++ {
		ruleID := strParam(nr.Params, fmt.Sprintf("SecurityGroupRule.%d.SecurityGroupRuleId", i))
		if ruleID == "" {
			ruleID = strParam(nr.Params, fmt.Sprintf("SecurityGroupRule.Item.%d.SecurityGroupRuleId", i))
		}
		if ruleID == "" {
			break
		}
		desc := strParam(nr.Params, fmt.Sprintf("SecurityGroupRule.%d.SecurityGroupRule.Description", i))
		if desc == "" {
			desc = strParam(nr.Params, fmt.Sprintf("SecurityGroupRule.Item.%d.SecurityGroupRule.Description", i))
		}
		if !p.applySGRuleDescription(sg, ruleID, desc, nil) {
			return nil, &model.ProviderError{Code: "InvalidSecurityGroupRuleId.NotFound", Message: "The specified security group rule does not exist", HTTPStatus: http.StatusBadRequest}
		}
		applied++
	}
	if applied == 0 {
		return nil, &model.ProviderError{Code: "InvalidSecurityGroupRuleId.NotFound", Message: "The specified security group rule does not exist", HTTPStatus: http.StatusBadRequest}
	}
	if err := p.saveSecurityGroup(ctx, nr.AccountID, nr.Region, sg); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *ComputeProvider) UpdateSecurityGroupRuleDescriptionsIngress(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.updateSGRuleDescriptions(ctx, nr, false)
}

func (p *ComputeProvider) UpdateSecurityGroupRuleDescriptionsEgress(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.updateSGRuleDescriptions(ctx, nr, true)
}

func (p *ComputeProvider) updateSGRuleDescriptions(ctx context.Context, nr *model.NormalizedRequest, egress bool) (*model.ProviderResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	sg, err := p.loadSecurityGroup(ctx, nr.AccountID, nr.Region, strParam(nr.Params, "GroupId"))
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidGroup.NotFound", Message: "security group not found", HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	applied := 0
	for i := 1; ; i++ {
		ruleID := strParam(nr.Params, fmt.Sprintf("SecurityGroupRuleDescription.%d.SecurityGroupRuleId", i))
		if ruleID == "" {
			ruleID = strParam(nr.Params, fmt.Sprintf("SecurityGroupRuleDescription.Item.%d.SecurityGroupRuleId", i))
		}
		if ruleID == "" {
			break
		}
		desc := strParam(nr.Params, fmt.Sprintf("SecurityGroupRuleDescription.%d.Description", i))
		if desc == "" {
			desc = strParam(nr.Params, fmt.Sprintf("SecurityGroupRuleDescription.Item.%d.Description", i))
		}
		if !p.applySGRuleDescription(sg, ruleID, desc, &egress) {
			return nil, &model.ProviderError{Code: "InvalidSecurityGroupRuleId.NotFound", Message: "The specified security group rule does not exist", HTTPStatus: http.StatusBadRequest}
		}
		applied++
	}
	if applied == 0 {
		return nil, &model.ProviderError{Code: "InvalidSecurityGroupRuleId.NotFound", Message: "The specified security group rule does not exist", HTTPStatus: http.StatusBadRequest}
	}
	if err := p.saveSecurityGroup(ctx, nr.AccountID, nr.Region, sg); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}
