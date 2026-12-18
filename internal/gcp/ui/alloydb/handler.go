package alloydbui

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"jaiscloud/internal/config"
	"jaiscloud/internal/gcp/ui/uihelper"
	"jaiscloud/internal/model"
)

// Handler serves AlloyDB UI API requests by calling the AlloyDB provider.
type Handler struct {
	provider ProviderInterface
	cfg      *config.Config
}

// NewHandler creates a Handler.
func NewHandler(p ProviderInterface, cfg *config.Config) *Handler {
	return &Handler{provider: p, cfg: cfg}
}

// account resolves the project for a request, falling back to the configured
// project when the inject-config middleware has not populated the context.
func (h *Handler) account(r *http.Request) string {
	if a := uihelper.AccountFrom(r); a != "" {
		return a
	}
	return h.cfg.AccountID
}

// nr builds a provider request addressed to the alloydb service.
func (h *Handler) nr(ctx context.Context, r *http.Request, action, region string, params map[string]any) *model.NormalizedRequest {
	nr := uihelper.NR(ctx, h.cfg, "alloydb", action, region, h.account(r))
	for k, v := range params {
		nr.Params[k] = v
	}
	return nr
}

// ─── mapping helpers ─────────────────────────────────────────────────────────

func str(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func mapAt(m map[string]any, key string) map[string]any {
	v, _ := m[key].(map[string]any)
	return v
}

func stringMapAt(m map[string]any, key string) map[string]string {
	raw := mapAt(m, key)
	if raw == nil {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func stringSlice(v any) []string {
	switch raw := v.(type) {
	case []string:
		return raw
	case []any:
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// resourceParts parses a GCP resource name of the form
// projects/{p}/locations/{l}/clusters/{c}/instances/{i} (or any prefix of it).
func resourceParts(name string) map[string]string {
	out := map[string]string{}
	parts := strings.Split(name, "/")
	for i := 0; i+1 < len(parts); i += 2 {
		switch parts[i] {
		case "projects":
			out["project"] = parts[i+1]
		case "locations":
			out["location"] = parts[i+1]
		case "clusters":
			out["cluster"] = parts[i+1]
		case "instances":
			out["instance"] = parts[i+1]
		case "users":
			out["user"] = parts[i+1]
		}
	}
	return out
}

func mapCluster(m map[string]any, fallbackProject, fallbackLocation string) Cluster {
	parts := resourceParts(str(m, "name"))
	project := parts["project"]
	if project == "" {
		project = fallbackProject
	}
	location := parts["location"]
	if location == "" {
		location = fallbackLocation
	}
	return Cluster{
		Name:                   str(m, "name"),
		ClusterID:              parts["cluster"],
		Project:                project,
		Location:               location,
		DisplayName:            str(m, "displayName"),
		State:                  str(m, "state"),
		ClusterType:            str(m, "clusterType"),
		DatabaseVersion:        str(m, "databaseVersion"),
		UID:                    str(m, "uid"),
		Etag:                   str(m, "etag"),
		Labels:                 stringMapAt(m, "labels"),
		Annotations:            stringMapAt(m, "annotations"),
		NetworkConfig:          mapAt(m, "networkConfig"),
		EncryptionConfig:       mapAt(m, "encryptionConfig"),
		EncryptionInfo:         mapAt(m, "encryptionInfo"),
		ContinuousBackupConfig: mapAt(m, "continuousBackupConfig"),
		ContinuousBackupInfo:   mapAt(m, "continuousBackupInfo"),
		AutomatedBackupPolicy:  mapAt(m, "automatedBackupPolicy"),
		PscConfig:              mapAt(m, "pscConfig"),
		CreateTime:             str(m, "createTime"),
		UpdateTime:             str(m, "updateTime"),
	}
}

func mapInstance(m map[string]any, fallbackProject, fallbackLocation, fallbackCluster string) Instance {
	parts := resourceParts(str(m, "name"))
	project := parts["project"]
	if project == "" {
		project = fallbackProject
	}
	location := parts["location"]
	if location == "" {
		location = fallbackLocation
	}
	clusterID := parts["cluster"]
	if clusterID == "" {
		clusterID = fallbackCluster
	}
	inst := Instance{
		Name:                      str(m, "name"),
		InstanceID:                parts["instance"],
		ClusterID:                 clusterID,
		Project:                   project,
		Location:                  location,
		DisplayName:               str(m, "displayName"),
		State:                     str(m, "state"),
		InstanceType:              str(m, "instanceType"),
		AvailabilityType:          str(m, "availabilityType"),
		ActivationPolicy:          str(m, "activationPolicy"),
		MachineConfig:             mapAt(m, "machineConfig"),
		NetworkConfig:             mapAt(m, "networkConfig"),
		PscInstanceConfig:         mapAt(m, "pscInstanceConfig"),
		ReadPoolConfig:            mapAt(m, "readPoolConfig"),
		QueryInsightsConfig:       mapAt(m, "queryInsightsConfig"),
		ObservabilityConfig:       mapAt(m, "observabilityConfig"),
		ClientConnectionConfig:    mapAt(m, "clientConnectionConfig"),
		IPAddress:                 str(m, "ipAddress"),
		PublicIPAddress:           str(m, "publicIpAddress"),
		OutboundPublicIPAddresses: stringSlice(m["outboundPublicIpAddresses"]),
		UID:                       str(m, "uid"),
		Etag:                      str(m, "etag"),
		CreateTime:                str(m, "createTime"),
		UpdateTime:                str(m, "updateTime"),
	}
	for _, raw := range uihelper.AsSlice(m["databaseFlags"]) {
		if flag, ok := raw.(map[string]any); ok {
			inst.DatabaseFlags = append(inst.DatabaseFlags, flag)
		}
	}
	return inst
}

func mapUser(m map[string]any, fallbackProject, fallbackLocation, fallbackCluster string) User {
	parts := resourceParts(str(m, "name"))
	project := parts["project"]
	if project == "" {
		project = fallbackProject
	}
	location := parts["location"]
	if location == "" {
		location = fallbackLocation
	}
	clusterID := parts["cluster"]
	if clusterID == "" {
		clusterID = fallbackCluster
	}
	return User{
		Name:          str(m, "name"),
		UserID:        parts["user"],
		ClusterID:     clusterID,
		Project:       project,
		Location:      location,
		UserType:      str(m, "userType"),
		DatabaseRoles: stringSlice(m["databaseRoles"]),
	}
}

func mapOperation(m map[string]any, fallbackProject, fallbackLocation string) Operation {
	parts := resourceParts(str(m, "name"))
	project := parts["project"]
	if project == "" {
		project = fallbackProject
	}
	location := parts["location"]
	if location == "" {
		location = fallbackLocation
	}
	meta := mapAt(m, "metadata")
	done, _ := m["done"].(bool)
	return Operation{
		Name:       str(m, "name"),
		Project:    project,
		Location:   location,
		Verb:       str(meta, "verb"),
		Target:     str(meta, "target"),
		Done:       done,
		CreateTime: str(meta, "createTime"),
		EndTime:    str(meta, "endTime"),
		Error:      mapAt(m, "error"),
	}
}

// ─── body / path helpers ─────────────────────────────────────────────────────

func decodeInput[T any](w http.ResponseWriter, r *http.Request) (T, bool) {
	var in T
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		uihelper.UIError(w, "InvalidArgument", "invalid JSON body", http.StatusBadRequest)
		return in, false
	}
	return in, true
}

func segment(w http.ResponseWriter, r *http.Request, key, label string) (string, bool) {
	v, ok := uihelper.Segment(r, key)
	if !ok {
		uihelper.UIError(w, "BadRequest", "invalid "+label, http.StatusBadRequest)
		return "", false
	}
	return v, true
}

type clusterTarget struct {
	project, location, cluster string
}

func (h *Handler) clusterPath(w http.ResponseWriter, r *http.Request) (clusterTarget, bool) {
	location, ok := segment(w, r, "location", "location")
	if !ok {
		return clusterTarget{}, false
	}
	cluster, ok := segment(w, r, "cluster", "cluster")
	if !ok {
		return clusterTarget{}, false
	}
	return clusterTarget{project: h.account(r), location: location, cluster: cluster}, true
}

// locations returns the location filter when supplied, otherwise every region
// the provider advertises.
func (h *Handler) locations(ctx context.Context, r *http.Request, action string) ([]string, error) {
	if loc := strings.TrimSpace(r.URL.Query().Get("location")); loc != "" {
		return []string{loc}, nil
	}
	nr := h.nr(ctx, r, "AlloyDB.ListLocations", "", nil)
	resp, err := h.provider.ListLocations(ctx, nr)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["locations"]) {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		id := str(m, "locationId")
		if id == "" {
			id = resourceParts(str(m, "name"))["location"]
		}
		if id != "" {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out, nil
}

// ─── Clusters ────────────────────────────────────────────────────────────────

// GET /clusters
func (h *Handler) ListClusters(w http.ResponseWriter, r *http.Request) {
	locs, err := h.locations(r.Context(), r, "AlloyDB.ListLocations")
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Cluster, 0)
	for _, loc := range locs {
		nr := h.nr(r.Context(), r, "AlloyDB.ListClusters", loc, map[string]any{"location": loc})
		resp, err := h.provider.ListClusters(r.Context(), nr)
		if err != nil {
			uihelper.WriteError(w, err)
			return
		}
		for _, raw := range uihelper.AsSlice(resp.Data["clusters"]) {
			if m, ok := raw.(map[string]any); ok {
				out = append(out, mapCluster(m, h.account(r), loc))
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Location != out[j].Location {
			return out[i].Location < out[j].Location
		}
		return out[i].ClusterID < out[j].ClusterID
	})
	uihelper.WriteJSON(w, ListClustersResponse{Clusters: out, Total: len(out)})
}

// POST /clusters
func (h *Handler) CreateCluster(w http.ResponseWriter, r *http.Request) {
	in, ok := decodeInput[ClusterWriteInput](w, r)
	if !ok {
		return
	}
	in.ClusterID = strings.TrimSpace(in.ClusterID)
	in.Location = strings.TrimSpace(in.Location)
	if in.ClusterID == "" {
		uihelper.UIError(w, "InvalidArgument", "cluster ID is required", http.StatusBadRequest)
		return
	}
	if in.Location == "" {
		uihelper.UIError(w, "InvalidArgument", "location is required", http.StatusBadRequest)
		return
	}
	body := map[string]any{}
	if in.DisplayName != "" {
		body["displayName"] = in.DisplayName
	}
	if in.ClusterType != "" {
		body["clusterType"] = in.ClusterType
	}
	if in.DatabaseVersion != "" {
		body["databaseVersion"] = in.DatabaseVersion
	}
	if in.Network != "" {
		body["networkConfig"] = map[string]any{"network": in.Network}
	}
	if in.Labels != nil {
		body["labels"] = in.Labels
	}
	if in.Annotations != nil {
		body["annotations"] = in.Annotations
	}
	if in.InitialUser != nil && (in.InitialUser.User != "" || in.InitialUser.Password != "") {
		iu := map[string]any{}
		if in.InitialUser.User != "" {
			iu["user"] = in.InitialUser.User
		}
		if in.InitialUser.Password != "" {
			iu["password"] = in.InitialUser.Password
		}
		body["initialUser"] = iu
	}
	nr := h.nr(r.Context(), r, "AlloyDB.CreateCluster", in.Location, map[string]any{
		"location":  in.Location,
		"clusterId": in.ClusterID,
		"body":      body,
	})
	if _, err := h.provider.CreateCluster(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	get := h.nr(r.Context(), r, "AlloyDB.GetCluster", in.Location, map[string]any{
		"location": in.Location,
		"cluster":  in.ClusterID,
	})
	resp, err := h.provider.GetCluster(r.Context(), get)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, mapCluster(resp.Data, h.account(r), in.Location))
}

// GET /clusters/{location}/{cluster}
func (h *Handler) GetCluster(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.GetCluster", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
	})
	resp, err := h.provider.GetCluster(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapCluster(resp.Data, target.project, target.location))
}

// PATCH /clusters/{location}/{cluster}
func (h *Handler) UpdateCluster(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	in, ok := decodeInput[ClusterWriteInput](w, r)
	if !ok {
		return
	}
	body := map[string]any{}
	mask := in.UpdateMask
	if mask == "" {
		fields := make([]string, 0, 3)
		body["displayName"] = in.DisplayName
		fields = append(fields, "displayName")
		if in.Labels != nil {
			body["labels"] = in.Labels
			fields = append(fields, "labels")
		}
		if in.Annotations != nil {
			body["annotations"] = in.Annotations
			fields = append(fields, "annotations")
		}
		mask = strings.Join(fields, ",")
	} else {
		body["displayName"] = in.DisplayName
		if in.Labels != nil {
			body["labels"] = in.Labels
		}
		if in.Annotations != nil {
			body["annotations"] = in.Annotations
		}
	}
	nr := h.nr(r.Context(), r, "AlloyDB.UpdateCluster", target.location, map[string]any{
		"location":   target.location,
		"cluster":    target.cluster,
		"body":       body,
		"updateMask": mask,
	})
	if _, err := h.provider.UpdateCluster(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	get := h.nr(r.Context(), r, "AlloyDB.GetCluster", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
	})
	resp, err := h.provider.GetCluster(r.Context(), get)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapCluster(resp.Data, target.project, target.location))
}

// DELETE /clusters/{location}/{cluster}
func (h *Handler) DeleteCluster(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.DeleteCluster", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
	})
	if _, err := h.provider.DeleteCluster(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ─── Instances ───────────────────────────────────────────────────────────────

// GET /clusters/{location}/{cluster}/instances
func (h *Handler) ListInstances(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.ListInstances", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
	})
	resp, err := h.provider.ListInstances(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Instance, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["instances"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapInstance(m, target.project, target.location, target.cluster))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].InstanceID < out[j].InstanceID })
	uihelper.WriteJSON(w, ListInstancesResponse{Instances: out, Total: len(out)})
}

func instanceBodyFrom(in InstanceWriteInput) map[string]any {
	body := map[string]any{}
	if in.DisplayName != "" {
		body["displayName"] = in.DisplayName
	}
	if in.InstanceType != "" {
		body["instanceType"] = in.InstanceType
	}
	if in.AvailabilityType != "" {
		body["availabilityType"] = in.AvailabilityType
	}
	if in.ActivationPolicy != "" {
		body["activationPolicy"] = in.ActivationPolicy
	}
	if in.MachineConfig != nil {
		body["machineConfig"] = in.MachineConfig
	}
	if in.NetworkConfig != nil {
		body["networkConfig"] = in.NetworkConfig
	}
	if in.PscInstanceConfig != nil {
		body["pscInstanceConfig"] = in.PscInstanceConfig
	}
	if in.ReadPoolConfig != nil {
		body["readPoolConfig"] = in.ReadPoolConfig
	}
	if len(in.DatabaseFlags) > 0 {
		body["databaseFlags"] = in.DatabaseFlags
	}
	if in.ClientConnectionConfig != nil {
		body["clientConnectionConfig"] = in.ClientConnectionConfig
	}
	return body
}

// POST /clusters/{location}/{cluster}/instances
func (h *Handler) CreateInstance(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	in, ok := decodeInput[InstanceWriteInput](w, r)
	if !ok {
		return
	}
	in.InstanceID = strings.TrimSpace(in.InstanceID)
	if in.InstanceID == "" {
		uihelper.UIError(w, "InvalidArgument", "instance ID is required", http.StatusBadRequest)
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.CreateInstance", target.location, map[string]any{
		"location":   target.location,
		"cluster":    target.cluster,
		"instanceId": in.InstanceID,
		"body":       instanceBodyFrom(in),
	})
	if _, err := h.provider.CreateInstance(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	get := h.nr(r.Context(), r, "AlloyDB.GetInstance", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
		"instance": in.InstanceID,
	})
	resp, err := h.provider.GetInstance(r.Context(), get)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, mapInstance(resp.Data, target.project, target.location, target.cluster))
}

// GET /clusters/{location}/{cluster}/instances/{instance}
func (h *Handler) GetInstance(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	instance, ok := segment(w, r, "instance", "instance")
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.GetInstance", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
		"instance": instance,
	})
	resp, err := h.provider.GetInstance(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapInstance(resp.Data, target.project, target.location, target.cluster))
}

// PATCH /clusters/{location}/{cluster}/instances/{instance}
func (h *Handler) UpdateInstance(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	instance, ok := segment(w, r, "instance", "instance")
	if !ok {
		return
	}
	in, ok := decodeInput[InstanceWriteInput](w, r)
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.UpdateInstance", target.location, map[string]any{
		"location":   target.location,
		"cluster":    target.cluster,
		"instance":   instance,
		"body":       instanceBodyFrom(in),
		"updateMask": in.UpdateMask,
	})
	if _, err := h.provider.UpdateInstance(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	get := h.nr(r.Context(), r, "AlloyDB.GetInstance", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
		"instance": instance,
	})
	resp, err := h.provider.GetInstance(r.Context(), get)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapInstance(resp.Data, target.project, target.location, target.cluster))
}

// DELETE /clusters/{location}/{cluster}/instances/{instance}
func (h *Handler) DeleteInstance(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	instance, ok := segment(w, r, "instance", "instance")
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.DeleteInstance", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
		"instance": instance,
	})
	if _, err := h.provider.DeleteInstance(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ─── Users ───────────────────────────────────────────────────────────────────

// GET /clusters/{location}/{cluster}/users
func (h *Handler) ListUsers(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.ListUsers", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
	})
	resp, err := h.provider.ListUsers(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]User, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["users"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapUser(m, target.project, target.location, target.cluster))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UserID < out[j].UserID })
	uihelper.WriteJSON(w, ListUsersResponse{Users: out, Total: len(out)})
}

// POST /clusters/{location}/{cluster}/users
func (h *Handler) CreateUser(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	in, ok := decodeInput[UserWriteInput](w, r)
	if !ok {
		return
	}
	in.UserID = strings.TrimSpace(in.UserID)
	if in.UserID == "" {
		uihelper.UIError(w, "InvalidArgument", "user ID is required", http.StatusBadRequest)
		return
	}
	body := map[string]any{}
	if in.UserType != "" {
		body["userType"] = in.UserType
	}
	if len(in.DatabaseRoles) > 0 {
		body["databaseRoles"] = in.DatabaseRoles
	}
	if in.Password != "" {
		body["password"] = in.Password
	}
	nr := h.nr(r.Context(), r, "AlloyDB.CreateUser", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
		"userId":   in.UserID,
		"body":     body,
	})
	resp, err := h.provider.CreateUser(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, mapUser(resp.Data, target.project, target.location, target.cluster))
}

// PATCH /clusters/{location}/{cluster}/users/{user}
func (h *Handler) UpdateUser(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	user, ok := segment(w, r, "user", "user")
	if !ok {
		return
	}
	in, ok := decodeInput[UserWriteInput](w, r)
	if !ok {
		return
	}
	body := map[string]any{}
	mask := in.UpdateMask
	if mask == "" {
		fields := make([]string, 0, 2)
		if in.UserType != "" {
			body["userType"] = in.UserType
			fields = append(fields, "userType")
		}
		if in.DatabaseRoles != nil {
			body["databaseRoles"] = in.DatabaseRoles
			fields = append(fields, "databaseRoles")
		}
		mask = strings.Join(fields, ",")
	} else {
		if in.UserType != "" {
			body["userType"] = in.UserType
		}
		if in.DatabaseRoles != nil {
			body["databaseRoles"] = in.DatabaseRoles
		}
	}
	nr := h.nr(r.Context(), r, "AlloyDB.UpdateUser", target.location, map[string]any{
		"location":   target.location,
		"cluster":    target.cluster,
		"user":       user,
		"body":       body,
		"updateMask": mask,
	})
	resp, err := h.provider.UpdateUser(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapUser(resp.Data, target.project, target.location, target.cluster))
}

// DELETE /clusters/{location}/{cluster}/users/{user}
func (h *Handler) DeleteUser(w http.ResponseWriter, r *http.Request) {
	target, ok := h.clusterPath(w, r)
	if !ok {
		return
	}
	user, ok := segment(w, r, "user", "user")
	if !ok {
		return
	}
	nr := h.nr(r.Context(), r, "AlloyDB.DeleteUser", target.location, map[string]any{
		"location": target.location,
		"cluster":  target.cluster,
		"user":     user,
	})
	if _, err := h.provider.DeleteUser(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ─── Operations / Locations ──────────────────────────────────────────────────

// GET /operations
func (h *Handler) ListOperations(w http.ResponseWriter, r *http.Request) {
	locs, err := h.locations(r.Context(), r, "AlloyDB.ListLocations")
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Operation, 0)
	for _, loc := range locs {
		nr := h.nr(r.Context(), r, "AlloyDB.ListOperations", loc, map[string]any{"location": loc})
		resp, err := h.provider.ListOperations(r.Context(), nr)
		if err != nil {
			uihelper.WriteError(w, err)
			return
		}
		for _, raw := range uihelper.AsSlice(resp.Data["operations"]) {
			if m, ok := raw.(map[string]any); ok {
				out = append(out, mapOperation(m, h.account(r), loc))
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreateTime != out[j].CreateTime {
			return out[i].CreateTime > out[j].CreateTime
		}
		return out[i].Name < out[j].Name
	})
	uihelper.WriteJSON(w, ListOperationsResponse{Operations: out, Total: len(out)})
}

// GET /locations
func (h *Handler) ListLocations(w http.ResponseWriter, r *http.Request) {
	nr := h.nr(r.Context(), r, "AlloyDB.ListLocations", "", nil)
	resp, err := h.provider.ListLocations(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Location, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["locations"]) {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		id := str(m, "locationId")
		if id == "" {
			id = resourceParts(str(m, "name"))["location"]
		}
		if id == "" {
			continue
		}
		out = append(out, Location{
			Name:        str(m, "name"),
			LocationID:  id,
			DisplayName: str(m, "displayName"),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LocationID < out[j].LocationID })
	uihelper.WriteJSON(w, ListLocationsResponse{Locations: out, Total: len(out)})
}

// GetDataPlane returns the AlloyDB SQL data-plane mode/endpoint/connection info.
func (h *Handler) GetDataPlane(w http.ResponseWriter, _ *http.Request) {
	info := h.provider.DataPlaneInfo()
	if info == nil {
		info = map[string]any{"mode": "off"}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(info)
}
