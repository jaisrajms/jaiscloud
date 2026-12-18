package rdsui

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"

	"jaiscloud/internal/aws/ui/uihelper"
	"jaiscloud/internal/config"
)

// Handler serves RDS UI API requests.
type Handler struct {
	provider ProviderInterface
	cfg      *config.Config
}

// NewHandler creates a Handler.
func NewHandler(p ProviderInterface, cfg *config.Config) *Handler {
	return &Handler{provider: p, cfg: cfg}
}

// GET /instances
func (h *Handler) ListDBInstances(w http.ResponseWriter, r *http.Request) {
	region := uihelper.RegionFrom(r)
	account := uihelper.AccountFrom(r)
	nr := uihelper.NR(r.Context(), h.cfg, "rds", "DescribeDBInstances", region, account)

	resp, err := h.provider.DescribeDBInstances(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}

	rawInstances := uihelper.AsSlice(resp.Data["DBInstances"])
	items := make([]DBInstance, 0, len(rawInstances))
	for _, raw := range rawInstances {
		if m, ok := raw.(map[string]any); ok {
			items = append(items, mapDBInstance(m))
		}
	}
	uihelper.WriteJSON(w, ListDBInstancesResponse{Items: items, Total: len(items)})
}

// POST /instances  body: { "id": "...", "engine": "mysql", "class": "db.t3.micro", "username": "admin", "password": "..." }
func (h *Handler) CreateDBInstance(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID                 string `json:"id"`
		Engine             string `json:"engine"`
		EngineVersion      string `json:"engineVersion"`
		Class              string `json:"class"`
		Username           string `json:"username"`
		Password           string `json:"password"`
		DBName             string `json:"dbName"`
		AllocatedStorage   int    `json:"allocatedStorage"`
		Port               int    `json:"port"`
		MultiAZ            bool   `json:"multiAZ"`
		PubliclyAccessible bool   `json:"publiclyAccessible"`
		StorageType        string `json:"storageType"`
		AvailabilityZone   string `json:"availabilityZone"`
		StorageEncrypted   bool   `json:"storageEncrypted"`
		DeletionProtection bool   `json:"deletionProtection"`
		SubnetGroup        string `json:"subnetGroup"`
		ParameterGroup     string `json:"parameterGroup"`
		OptionGroup        string `json:"optionGroup"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		uihelper.UIError(w, "BadRequest", "invalid request body", http.StatusBadRequest)
		return
	}
	if req.ID == "" {
		uihelper.UIError(w, "BadRequest", "id is required", http.StatusBadRequest)
		return
	}

	region := uihelper.RegionFrom(r)
	account := uihelper.AccountFrom(r)
	nr := uihelper.NR(r.Context(), h.cfg, "rds", "CreateDBInstance", region, account)
	nr.Params["DBInstanceIdentifier"] = req.ID
	if req.Engine != "" {
		nr.Params["Engine"] = req.Engine
	}
	if req.EngineVersion != "" {
		nr.Params["EngineVersion"] = req.EngineVersion
	}
	if req.Class != "" {
		nr.Params["DBInstanceClass"] = req.Class
	}
	if req.Username != "" {
		nr.Params["MasterUsername"] = req.Username
	}
	if req.Password != "" {
		nr.Params["MasterUserPassword"] = req.Password
	}
	if req.DBName != "" {
		nr.Params["DBName"] = req.DBName
	}
	if req.AllocatedStorage > 0 {
		nr.Params["AllocatedStorage"] = req.AllocatedStorage
	}
	if req.Port > 0 {
		nr.Params["Port"] = req.Port
	}
	if req.MultiAZ {
		nr.Params["MultiAZ"] = true
	}
	if req.PubliclyAccessible {
		nr.Params["PubliclyAccessible"] = true
	}
	if req.StorageType != "" {
		nr.Params["StorageType"] = req.StorageType
	}
	if req.AvailabilityZone != "" {
		nr.Params["AvailabilityZone"] = req.AvailabilityZone
	}
	if req.StorageEncrypted {
		nr.Params["StorageEncrypted"] = true
	}
	if req.DeletionProtection {
		nr.Params["DeletionProtection"] = true
	}
	if req.SubnetGroup != "" {
		nr.Params["DBSubnetGroupName"] = req.SubnetGroup
	}
	if req.ParameterGroup != "" {
		nr.Params["DBParameterGroupName"] = req.ParameterGroup
	}
	if req.OptionGroup != "" {
		nr.Params["OptionGroupName"] = req.OptionGroup
	}

	resp, err := h.provider.CreateDBInstance(r.Context(), nr)
	if err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
	uihelper.WriteJSON(w, resp.Data)
}

// DELETE /instances/{id}
func (h *Handler) DeleteDBInstance(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	region := uihelper.RegionFrom(r)
	account := uihelper.AccountFrom(r)
	nr := uihelper.NR(r.Context(), h.cfg, "rds", "DeleteDBInstance", region, account)
	nr.Params["DBInstanceIdentifier"] = id

	if _, err := h.provider.DeleteDBInstance(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// POST /instances/{id}/start
func (h *Handler) StartDBInstance(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	region := uihelper.RegionFrom(r)
	account := uihelper.AccountFrom(r)
	nr := uihelper.NR(r.Context(), h.cfg, "rds", "StartDBInstance", region, account)
	nr.Params["DBInstanceIdentifier"] = id

	if _, err := h.provider.StartDBInstance(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// POST /instances/{id}/stop
func (h *Handler) StopDBInstance(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	region := uihelper.RegionFrom(r)
	account := uihelper.AccountFrom(r)
	nr := uihelper.NR(r.Context(), h.cfg, "rds", "StopDBInstance", region, account)
	nr.Params["DBInstanceIdentifier"] = id

	if _, err := h.provider.StopDBInstance(r.Context(), nr); err != nil {
		uihelper.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// helpers

func mapDBInstance(m map[string]any) DBInstance {
	d := DBInstance{
		ID:                 strAny(m, "DBInstanceIdentifier"),
		Status:             strAny(m, "DBInstanceStatus"),
		Engine:             strAny(m, "Engine"),
		EngineVersion:      strAny(m, "EngineVersion"),
		Class:              strAny(m, "DBInstanceClass"),
		ARN:                strAny(m, "DBInstanceArn"),
		AllocatedStorage:   intAny(m["AllocatedStorage"]),
		MultiAZ:            boolAny(m["MultiAZ"]),
		PubliclyAccessible: boolAny(m["PubliclyAccessible"]),
		AvailabilityZone:   strAny(m, "AvailabilityZone"),
		DBName:             strAny(m, "DBName"),
		MasterUsername:     strAny(m, "MasterUsername"),
		StorageType:        strAny(m, "StorageType"),
		StorageEncrypted:   boolAny(m["StorageEncrypted"]),
		DeletionProtection: boolAny(m["DeletionProtection"]),
		SubnetGroup:        strAny(m, "DBSubnetGroupName"),
	}
	if ep, ok := m["Endpoint"].(map[string]any); ok {
		d.Endpoint = strAny(ep, "Address")
		d.Port = intAny(ep["Port"])
	}
	if d.Port == 0 {
		d.Port = intAny(m["Port"])
	}
	if groups := uihelper.AsSlice(m["DBParameterGroups"]); len(groups) > 0 {
		if g, ok := groups[0].(map[string]any); ok {
			d.ParameterGroup = strAny(g, "DBParameterGroupName")
		}
	}
	if groups := uihelper.AsSlice(m["OptionGroupMemberships"]); len(groups) > 0 {
		if g, ok := groups[0].(map[string]any); ok {
			d.OptionGroup = strAny(g, "OptionGroupName")
		}
	}
	return d
}

func strAny(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

// intAny reads the numeric fields RDS emits as Query-protocol strings ("3306")
// or as JSON numbers when the provider is called in-process.
func intAny(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		i := 0
		for _, r := range n {
			if r < '0' || r > '9' {
				break
			}
			i = i*10 + int(r-'0')
		}
		return i
	default:
		return 0
	}
}

func boolAny(v any) bool {
	switch b := v.(type) {
	case bool:
		return b
	case string:
		return b == "true" || b == "TRUE" || b == "True"
	default:
		return false
	}
}
