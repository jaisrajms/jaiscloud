// Package guardduty implements the GuardDuty Malware Protection Plan API surface.
package guardduty

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtMalwareProtectionPlan = "guardduty_malware_protection_plan"
)

// Provider handles GuardDuty malware protection plans.
type Provider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *Provider {
	return &Provider{resources: resources}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"GuardDuty.CreateMalwareProtectionPlan": p.CreateMalwareProtectionPlan,
		"GuardDuty.GetMalwareProtectionPlan":    p.GetMalwareProtectionPlan,
		"GuardDuty.UpdateMalwareProtectionPlan": p.UpdateMalwareProtectionPlan,
		"GuardDuty.DeleteMalwareProtectionPlan": p.DeleteMalwareProtectionPlan,
		"GuardDuty.ListMalwareProtectionPlans":  p.ListMalwareProtectionPlans,
		"GuardDuty.TagResource":                 p.TagResource,
		"GuardDuty.UntagResource":               p.UntagResource,
		"GuardDuty.ListTagsForResource":         p.ListTagsForResource,
	}
}

type malwareProtectionPlan struct {
	ID                string            `json:"id"`
	ARN               string            `json:"arn"`
	CreatedAt         time.Time         `json:"createdAt"`
	Role              string            `json:"role"`
	ProtectedResource protectedResource `json:"protectedResource"`
	Actions           *actions          `json:"actions,omitempty"`
	Status            string            `json:"status"`
	Tags              map[string]string `json:"tags,omitempty"`
}

type protectedResource struct {
	S3Bucket *s3Bucket `json:"s3Bucket,omitempty"`
}

type s3Bucket struct {
	BucketName     string   `json:"bucketName,omitempty"`
	ObjectPrefixes []string `json:"objectPrefixes,omitempty"`
}

type actions struct {
	Tagging *taggingAction `json:"tagging,omitempty"`
}

type taggingAction struct {
	Status string `json:"status"`
}

func (p *Provider) CreateMalwareProtectionPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	role := strParam(nr.Params, "role")
	if role == "" {
		return nil, badRequest("role is required")
	}
	resourceMap, _ := nr.Params["protectedResource"].(map[string]any)
	s3Map, _ := resourceMap["s3Bucket"].(map[string]any)
	bucketName, _ := s3Map["bucketName"].(string)
	if bucketName == "" {
		return nil, badRequest("protectedResource.s3Bucket.bucketName is required")
	}

	id, err := newPlanID()
	if err != nil {
		return nil, err
	}
	plan := malwareProtectionPlan{
		ID:        id,
		ARN:       nr.ResourceID("guardduty-malware-protection-plan", id),
		CreatedAt: clock.Now(),
		Role:      role,
		ProtectedResource: protectedResource{
			S3Bucket: &s3Bucket{
				BucketName:     bucketName,
				ObjectPrefixes: stringSlice(s3Map["objectPrefixes"]),
			},
		},
		Status: "ACTIVE",
		Tags:   stringMap(nr.Params["tags"]),
	}
	if rawActions, ok := nr.Params["actions"].(map[string]any); ok {
		plan.Actions = actionsFromMap(rawActions)
	}
	data, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{
		Type: rtMalwareProtectionPlan, ID: id, Data: data,
	}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"malwareProtectionPlanId": id}), nil
}

func (p *Provider) GetMalwareProtectionPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	plan, err := p.getPlan(ctx, nr, planIDFromRequest(nr))
	if err != nil {
		return nil, err
	}
	return provider.OK(planToWire(plan)), nil
}

func (p *Provider) UpdateMalwareProtectionPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := planIDFromRequest(nr)
	if id == "" {
		return nil, badRequest("malwareProtectionPlanId is required")
	}
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtMalwareProtectionPlan, id,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return current, store.ErrNotFound
			}
			var plan malwareProtectionPlan
			if err := json.Unmarshal(current.Data, &plan); err != nil {
				return current, err
			}
			if v, ok := nr.Params["role"].(string); ok {
				plan.Role = v
			}
			if rawActions, ok := nr.Params["actions"].(map[string]any); ok {
				mergeActions(&plan.Actions, rawActions)
			}
			if resourceMap, ok := nr.Params["protectedResource"].(map[string]any); ok {
				if s3Map, ok := resourceMap["s3Bucket"].(map[string]any); ok {
					if _, present := s3Map["objectPrefixes"]; present && plan.ProtectedResource.S3Bucket != nil {
						plan.ProtectedResource.S3Bucket.ObjectPrefixes = stringSlice(s3Map["objectPrefixes"])
					}
				}
			}
			data, err := json.Marshal(plan)
			if err != nil {
				return current, err
			}
			current.Data = data
			return current, nil
		})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFound(id)
		}
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: http.StatusOK, Data: nil}, nil
}

func (p *Provider) DeleteMalwareProtectionPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := planIDFromRequest(nr)
	if id == "" {
		return nil, badRequest("malwareProtectionPlanId is required")
	}
	if _, err := p.getPlan(ctx, nr, id); err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtMalwareProtectionPlan, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFound(id)
		}
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: http.StatusOK, Data: nil}, nil
}

func (p *Provider) ListMalwareProtectionPlans(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtMalwareProtectionPlan, "")
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.ID)
	}
	token := strParam(nr.Params, "nextToken")
	page, next, pgErr := pagination.Paginate(ids, 100, token, "ListMalwareProtectionPlans")
	if pgErr != nil {
		return nil, badRequest(pgErr.Error())
	}
	summaries := make([]map[string]any, 0, len(page))
	for _, id := range page {
		summaries = append(summaries, map[string]any{"malwareProtectionPlanId": id})
	}
	data := map[string]any{"malwareProtectionPlans": summaries}
	if next != "" {
		data["nextToken"] = next
	}
	return provider.OK(data), nil
}

func (p *Provider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "resourceArn")
	id := planIDFromARN(arn)
	if id == "" {
		return nil, notFound(arn)
	}
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtMalwareProtectionPlan, id,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return current, store.ErrNotFound
			}
			var plan malwareProtectionPlan
			if err := json.Unmarshal(current.Data, &plan); err != nil {
				return current, err
			}
			if plan.ARN != arn {
				return current, store.ErrNotFound
			}
			if plan.Tags == nil {
				plan.Tags = map[string]string{}
			}
			for k, v := range stringMap(nr.Params["tags"]) {
				plan.Tags[k] = v
			}
			data, err := json.Marshal(plan)
			if err != nil {
				return current, err
			}
			current.Data = data
			return current, nil
		})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFound(arn)
		}
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: http.StatusNoContent, Data: nil}, nil
}

func (p *Provider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "resourceArn")
	id := planIDFromARN(arn)
	if id == "" {
		return nil, notFound(arn)
	}
	keys := stringList(nr.Params["tagKeys"])
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtMalwareProtectionPlan, id,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return current, store.ErrNotFound
			}
			var plan malwareProtectionPlan
			if err := json.Unmarshal(current.Data, &plan); err != nil {
				return current, err
			}
			if plan.ARN != arn {
				return current, store.ErrNotFound
			}
			for _, key := range keys {
				delete(plan.Tags, key)
			}
			data, err := json.Marshal(plan)
			if err != nil {
				return current, err
			}
			current.Data = data
			return current, nil
		})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFound(arn)
		}
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: http.StatusNoContent, Data: nil}, nil
}

func (p *Provider) ListTagsForResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "resourceArn")
	plan, err := p.getPlanByARN(ctx, nr, arn)
	if err != nil {
		return nil, err
	}
	tags := plan.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	return provider.OK(map[string]any{"tags": tags}), nil
}

func (p *Provider) getPlan(ctx context.Context, nr *model.NormalizedRequest, id string) (malwareProtectionPlan, error) {
	if id == "" {
		return malwareProtectionPlan{}, badRequest("malwareProtectionPlanId is required")
	}
	entry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtMalwareProtectionPlan, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return malwareProtectionPlan{}, notFound(id)
		}
		return malwareProtectionPlan{}, err
	}
	var plan malwareProtectionPlan
	if err := json.Unmarshal(entry.Data, &plan); err != nil {
		return malwareProtectionPlan{}, err
	}
	return plan, nil
}

func (p *Provider) getPlanByARN(ctx context.Context, nr *model.NormalizedRequest, arn string) (malwareProtectionPlan, error) {
	id := planIDFromARN(arn)
	if id == "" {
		return malwareProtectionPlan{}, notFound(arn)
	}
	plan, err := p.getPlan(ctx, nr, id)
	if err != nil {
		return malwareProtectionPlan{}, err
	}
	if plan.ARN != arn {
		return malwareProtectionPlan{}, notFound(arn)
	}
	return plan, nil
}

func planToWire(plan malwareProtectionPlan) map[string]any {
	out := map[string]any{
		"arn":       plan.ARN,
		"createdAt": plan.CreatedAt.Unix(),
		"role":      plan.Role,
		"status":    plan.Status,
		"tags":      nonNilMap(plan.Tags),
	}
	if plan.ProtectedResource.S3Bucket != nil {
		s3 := map[string]any{"bucketName": plan.ProtectedResource.S3Bucket.BucketName}
		if len(plan.ProtectedResource.S3Bucket.ObjectPrefixes) > 0 {
			s3["objectPrefixes"] = plan.ProtectedResource.S3Bucket.ObjectPrefixes
		}
		out["protectedResource"] = map[string]any{"s3Bucket": s3}
	}
	if plan.Actions != nil {
		out["actions"] = actionsToWire(plan.Actions)
	}
	return out
}

func actionsFromMap(raw map[string]any) *actions {
	a := &actions{}
	mergeActions(&a, raw)
	if a.Tagging == nil {
		return nil
	}
	return a
}

func mergeActions(dst **actions, raw map[string]any) {
	if *dst == nil {
		*dst = &actions{}
	}
	if taggingMap, ok := raw["tagging"].(map[string]any); ok {
		if status, ok := taggingMap["status"].(string); ok {
			(*dst).Tagging = &taggingAction{Status: status}
		}
	}
}

func actionsToWire(a *actions) map[string]any {
	out := map[string]any{}
	if a != nil && a.Tagging != nil {
		out["tagging"] = map[string]any{"status": a.Tagging.Status}
	}
	return out
}

func planIDFromRequest(nr *model.NormalizedRequest) string {
	for _, key := range []string{"malwareProtectionPlanId", "MalwareProtectionPlanId"} {
		if v, _ := nr.Params[key].(string); v != "" {
			return v
		}
	}
	return ""
}

func planIDFromARN(arn string) string {
	if arn == "" {
		return ""
	}
	const marker = ":malware-protection-plan/"
	i := strings.LastIndex(arn, marker)
	if i < 0 {
		return ""
	}
	return arn[i+len(marker):]
}

func newPlanID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func notFound(id string) error {
	return &model.ProviderError{Code: "ResourceNotFoundException", Message: "resource " + id + " not found", HTTPStatus: http.StatusNotFound}
}

func badRequest(msg string) error {
	return &model.ProviderError{Code: "BadRequestException", Message: msg, HTTPStatus: http.StatusBadRequest}
}

func strParam(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func stringMap(v any) map[string]string {
	switch raw := v.(type) {
	case map[string]any:
		out := make(map[string]string, len(raw))
		for k, val := range raw {
			if s, ok := val.(string); ok {
				out[k] = s
			}
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(raw))
		for k, val := range raw {
			out[k] = val
		}
		return out
	default:
		return nil
	}
}

func stringSlice(v any) []string {
	switch raw := v.(type) {
	case []any:
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return append([]string(nil), raw...)
	default:
		return nil
	}
}

func stringList(v any) []string {
	if ss := stringSlice(v); len(ss) > 0 {
		return ss
	}
	if s, ok := v.(string); ok && s != "" {
		return []string{s}
	}
	return nil
}

func nonNilMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}
