package cloudsqlui

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"jaiscloud/internal/config"
	"jaiscloud/internal/gcp/ui/uihelper"
)

// Handler serves Cloud SQL UI API requests by calling the Cloud SQL provider.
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

// ─── mapping helpers ─────────────────────────────────────────────────────────

func str(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func mapAt(m map[string]any, key string) map[string]any {
	v, _ := m[key].(map[string]any)
	return v
}

func intString(v any) string {
	switch n := v.(type) {
	case string:
		return n
	case float64:
		if n == float64(int64(n)) {
			return json.Number(strings.TrimSpace(jsonNumber(n))).String()
		}
		return jsonNumber(n)
	case int:
		return jsonInt(n)
	case int64:
		return jsonInt64(n)
	default:
		return ""
	}
}

func jsonNumber(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

func jsonInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func jsonInt64(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func mapInstance(m map[string]any) Instance {
	inst := Instance{
		Name:                       str(m, "name"),
		Project:                    str(m, "project"),
		Region:                     str(m, "region"),
		DatabaseVersion:            str(m, "databaseVersion"),
		State:                      str(m, "state"),
		InstanceType:               str(m, "instanceType"),
		BackendType:                str(m, "backendType"),
		ConnectionName:             str(m, "connectionName"),
		ServiceAccountEmailAddress: str(m, "serviceAccountEmailAddress"),
		CreateTime:                 str(m, "createTime"),
		GceZone:                    str(m, "gceZone"),
		SelfLink:                   str(m, "selfLink"),
		Etag:                       str(m, "etag"),
		DatabaseInstalledVersion:   str(m, "databaseInstalledVersion"),
		Settings:                   mapAt(m, "settings"),
		ServerCaCert:               mapAt(m, "serverCaCert"),
	}
	if settings := mapAt(m, "settings"); settings != nil {
		inst.Tier = str(settings, "tier")
		inst.DataDiskSizeGb = intString(settings["dataDiskSizeGb"])
		inst.AvailabilityType = str(settings, "availabilityType")
	}
	for _, raw := range uihelper.AsSlice(m["ipAddresses"]) {
		if ip, ok := raw.(map[string]any); ok {
			inst.IPAddresses = append(inst.IPAddresses, IPAddress{
				Type:      str(ip, "type"),
				IPAddress: str(ip, "ipAddress"),
			})
		}
	}
	return inst
}

func mapDatabase(m map[string]any) Database {
	return Database{
		Name:      str(m, "name"),
		Instance:  str(m, "instance"),
		Project:   str(m, "project"),
		Charset:   str(m, "charset"),
		Collation: str(m, "collation"),
		SelfLink:  str(m, "selfLink"),
	}
}

func mapUser(m map[string]any) User {
	return User{
		Name:                 str(m, "name"),
		Host:                 str(m, "host"),
		Type:                 str(m, "type"),
		Instance:             str(m, "instance"),
		Project:              str(m, "project"),
		DualPasswordType:     str(m, "dualPasswordType"),
		PasswordPolicy:       mapAt(m, "passwordPolicy"),
		SQLServerUserDetails: mapAt(m, "sqlserverUserDetails"),
	}
}

func mapSslCert(m map[string]any) SslCert {
	return SslCert{
		CommonName:       str(m, "commonName"),
		Cert:             str(m, "cert"),
		CertSerialNumber: str(m, "certSerialNumber"),
		Sha1Fingerprint:  str(m, "sha1Fingerprint"),
		CreateTime:       str(m, "createTime"),
		ExpirationTime:   str(m, "expirationTime"),
		SelfLink:         str(m, "selfLink"),
	}
}

func mapOperation(m map[string]any) Operation {
	return Operation{
		Name:          str(m, "name"),
		Kind:          str(m, "kind"),
		OperationType: str(m, "operationType"),
		Status:        str(m, "status"),
		TargetID:      str(m, "targetId"),
		TargetLink:    str(m, "targetLink"),
		TargetProject: str(m, "targetProject"),
		SelfLink:      str(m, "selfLink"),
		InsertTime:    str(m, "insertTime"),
		StartTime:     str(m, "startTime"),
		EndTime:       str(m, "endTime"),
		User:          str(m, "user"),
	}
}

// ─── body / path helpers ─────────────────────────────────────────────────────

func decodeBodyMap(w http.ResponseWriter, r *http.Request) (map[string]any, bool) {
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body == nil {
		uihelper.UIError(w, "InvalidArgument", "invalid JSON body", http.StatusBadRequest)
		return nil, false
	}
	return body, true
}

func decodeInput[T any](w http.ResponseWriter, r *http.Request) (T, bool) {
	var in T
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		uihelper.UIError(w, "InvalidArgument", "invalid JSON body", http.StatusBadRequest)
		return in, false
	}
	return in, true
}

func (h *Handler) instanceTarget(w http.ResponseWriter, r *http.Request) (string, bool) {
	instance, ok := uihelper.Segment(r, "instance")
	if !ok {
		uihelper.UIError(w, "BadRequest", "invalid instance", http.StatusBadRequest)
		return "", false
	}
	return instance, true
}

func (h *Handler) instanceAndSegment(w http.ResponseWriter, r *http.Request, key, label string) (string, string, bool) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return "", "", false
	}
	value, ok := uihelper.Segment(r, key)
	if !ok {
		uihelper.UIError(w, "BadRequest", "invalid "+label, http.StatusBadRequest)
		return "", "", false
	}
	return instance, value, true
}

// ─── Instances ───────────────────────────────────────────────────────────────

// GET /instances
func (h *Handler) ListInstances(w http.ResponseWriter, r *http.Request) {
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesList", "global", h.account(r))
	resp, err := h.provider.InstancesList(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Instance, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["items"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapInstance(m))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	uihelper.WriteJSON(w, ListInstancesResponse{Instances: out, Total: len(out)})
}

// POST /instances
func (h *Handler) CreateInstance(w http.ResponseWriter, r *http.Request) {
	body, ok := decodeBodyMap(w, r)
	if !ok {
		return
	}
	name, _ := body["name"].(string)
	if strings.TrimSpace(name) == "" {
		uihelper.UIError(w, "InvalidArgument", "instance name is required", http.StatusBadRequest)
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesInsert", "global", h.account(r))
	nr.Params["body"] = body
	if _, err := h.provider.InstancesInsert(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	get := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesGet", "global", h.account(r))
	get.Params["instance"] = name
	resp, err := h.provider.InstancesGet(r.Context(), get)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, mapInstance(resp.Data))
}

// GET /instances/{instance}
func (h *Handler) GetInstance(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesGet", "global", h.account(r))
	nr.Params["instance"] = instance
	resp, err := h.provider.InstancesGet(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapInstance(resp.Data))
}

// PATCH /instances/{instance}
func (h *Handler) PatchInstance(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	body, ok := decodeBodyMap(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesPatch", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["body"] = body
	if _, err := h.provider.InstancesPatch(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	get := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesGet", "global", h.account(r))
	get.Params["instance"] = instance
	resp, err := h.provider.InstancesGet(r.Context(), get)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, mapInstance(resp.Data))
}

// DELETE /instances/{instance}
func (h *Handler) DeleteInstance(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesDelete", "global", h.account(r))
	nr.Params["instance"] = instance
	if _, err := h.provider.InstancesDelete(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// POST /instances/{instance}/restart
func (h *Handler) RestartInstance(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.InstancesRestart", "global", h.account(r))
	nr.Params["instance"] = instance
	resp, err := h.provider.InstancesRestart(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, resp.Data)
}

// ─── Databases ───────────────────────────────────────────────────────────────

// GET /instances/{instance}/databases
func (h *Handler) ListDatabases(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.DatabasesList", "global", h.account(r))
	nr.Params["instance"] = instance
	resp, err := h.provider.DatabasesList(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Database, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["items"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapDatabase(m))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	uihelper.WriteJSON(w, ListDatabasesResponse{Databases: out, Total: len(out)})
}

// POST /instances/{instance}/databases
func (h *Handler) CreateDatabase(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	body, ok := decodeBodyMap(w, r)
	if !ok {
		return
	}
	name, _ := body["name"].(string)
	if strings.TrimSpace(name) == "" {
		uihelper.UIError(w, "InvalidArgument", "database name is required", http.StatusBadRequest)
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.DatabasesInsert", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["body"] = body
	if _, err := h.provider.DatabasesInsert(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, mapDatabase(map[string]any{
		"name":      name,
		"instance":  instance,
		"project":   h.account(r),
		"charset":   str(body, "charset"),
		"collation": str(body, "collation"),
	}))
}

// PATCH /instances/{instance}/databases/{database}
func (h *Handler) UpdateDatabase(w http.ResponseWriter, r *http.Request) {
	instance, database, ok := h.instanceAndSegment(w, r, "database", "database")
	if !ok {
		return
	}
	body, ok := decodeBodyMap(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.DatabasesPatch", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["database"] = database
	nr.Params["body"] = body
	resp, err := h.provider.DatabasesPatch(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, resp.Data)
}

// DELETE /instances/{instance}/databases/{database}
func (h *Handler) DeleteDatabase(w http.ResponseWriter, r *http.Request) {
	instance, database, ok := h.instanceAndSegment(w, r, "database", "database")
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.DatabasesDelete", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["database"] = database
	if _, err := h.provider.DatabasesDelete(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ─── Users ───────────────────────────────────────────────────────────────────

// GET /instances/{instance}/users
func (h *Handler) ListUsers(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.UsersList", "global", h.account(r))
	nr.Params["instance"] = instance
	resp, err := h.provider.UsersList(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]User, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["items"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapUser(m))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Host < out[j].Host
	})
	uihelper.WriteJSON(w, ListUsersResponse{Users: out, Total: len(out)})
}

// POST /instances/{instance}/users
func (h *Handler) CreateUser(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	in, ok := decodeInput[UserWriteInput](w, r)
	if !ok {
		return
	}
	if strings.TrimSpace(in.Name) == "" {
		uihelper.UIError(w, "InvalidArgument", "user name is required", http.StatusBadRequest)
		return
	}
	body := map[string]any{}
	if in.Name != "" {
		body["name"] = in.Name
	}
	if in.Host != "" {
		body["host"] = in.Host
	}
	if in.Password != "" {
		body["password"] = in.Password
	}
	if in.Type != "" {
		body["type"] = in.Type
	}
	if in.PasswordPolicy != nil {
		body["passwordPolicy"] = in.PasswordPolicy
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.UsersInsert", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["body"] = body
	if _, err := h.provider.UsersInsert(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	userType := in.Type
	if userType == "" {
		userType = "BUILT_IN"
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, mapUser(map[string]any{
		"name":           in.Name,
		"host":           in.Host,
		"type":           userType,
		"instance":       instance,
		"project":        h.account(r),
		"passwordPolicy": in.PasswordPolicy,
	}))
}

// PUT /instances/{instance}/users/{user}
func (h *Handler) UpdateUser(w http.ResponseWriter, r *http.Request) {
	instance, user, ok := h.instanceAndSegment(w, r, "user", "user")
	if !ok {
		return
	}
	body, ok := decodeBodyMap(w, r)
	if !ok {
		return
	}
	body["name"] = user
	if host := r.URL.Query().Get("host"); host != "" {
		if _, present := body["host"]; !present {
			body["host"] = host
		}
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.UsersUpdate", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["user"] = user
	if host := str(body, "host"); host != "" {
		nr.Params["host"] = host
	}
	nr.Params["body"] = body
	resp, err := h.provider.UsersUpdate(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	uihelper.WriteJSON(w, resp.Data)
}

// DELETE /instances/{instance}/users/{user}
func (h *Handler) DeleteUser(w http.ResponseWriter, r *http.Request) {
	instance, user, ok := h.instanceAndSegment(w, r, "user", "user")
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.UsersDelete", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["user"] = user
	if host := r.URL.Query().Get("host"); host != "" {
		nr.Params["host"] = host
	}
	if _, err := h.provider.UsersDelete(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ─── SSL certificates ────────────────────────────────────────────────────────

// GET /instances/{instance}/sslCerts
func (h *Handler) ListSslCerts(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.SslCertsList", "global", h.account(r))
	nr.Params["instance"] = instance
	resp, err := h.provider.SslCertsList(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]SslCert, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["items"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapSslCert(m))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Sha1Fingerprint < out[j].Sha1Fingerprint })
	uihelper.WriteJSON(w, ListSslCertsResponse{Certs: out, Total: len(out)})
}

// POST /instances/{instance}/sslCerts
func (h *Handler) CreateSslCert(w http.ResponseWriter, r *http.Request) {
	instance, ok := h.instanceTarget(w, r)
	if !ok {
		return
	}
	body, ok := decodeBodyMap(w, r)
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.SslCertsInsert", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["body"] = body
	resp, err := h.provider.SslCertsInsert(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := SslCertInsertResponse{Operation: mapAt(resp.Data, "operation"), ServerCaCert: mapAt(resp.Data, "serverCaCert")}
	if client, ok := resp.Data["clientCert"].(map[string]any); ok {
		if info, ok := client["certInfo"].(map[string]any); ok {
			out.ClientCert.CertInfo = mapSslCert(info)
		}
		out.ClientCert.CertPrivateKey = str(client, "certPrivateKey")
	}
	uihelper.WriteJSONStatus(w, http.StatusCreated, out)
}

// DELETE /instances/{instance}/sslCerts/{fingerprint}
func (h *Handler) DeleteSslCert(w http.ResponseWriter, r *http.Request) {
	instance, fingerprint, ok := h.instanceAndSegment(w, r, "fingerprint", "fingerprint")
	if !ok {
		return
	}
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.SslCertsDelete", "global", h.account(r))
	nr.Params["instance"] = instance
	nr.Params["sha1Fingerprint"] = fingerprint
	if _, err := h.provider.SslCertsDelete(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ─── Operations / Tiers ─────────────────────────────────────────────────────

// GET /operations
func (h *Handler) ListOperations(w http.ResponseWriter, r *http.Request) {
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.OperationsList", "global", h.account(r))
	if v := r.URL.Query().Get("maxResults"); v != "" {
		nr.Params["maxResults"] = v
	}
	resp, err := h.provider.OperationsList(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Operation, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["items"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, mapOperation(m))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].InsertTime != out[j].InsertTime {
			return out[i].InsertTime > out[j].InsertTime
		}
		return out[i].Name < out[j].Name
	})
	uihelper.WriteJSON(w, ListOperationsResponse{Operations: out, Total: len(out)})
}

// GET /tiers
func (h *Handler) ListTiers(w http.ResponseWriter, r *http.Request) {
	nr := uihelper.NR(r.Context(), h.cfg, "sqladmin", "CloudSQL.TiersList", "global", h.account(r))
	resp, err := h.provider.ListTiers(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	out := make([]Tier, 0)
	for _, raw := range uihelper.AsSlice(resp.Data["items"]) {
		if m, ok := raw.(map[string]any); ok {
			out = append(out, Tier{
				Tier:      str(m, "tier"),
				Region:    str(m, "region"),
				RAM:       str(m, "RAM"),
				DiskQuota: str(m, "DiskQuota"),
			})
		}
	}
	uihelper.WriteJSON(w, ListTiersResponse{Tiers: out, Total: len(out)})
}
