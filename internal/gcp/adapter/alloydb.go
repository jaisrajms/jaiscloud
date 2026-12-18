package gcp

import (
	"encoding/json"
	"net/http"
	"strings"

	"jaiscloud/internal/gcp/gcperr"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
)

// AlloyDBCodec decodes the AlloyDB for PostgreSQL Admin REST API
// (alloydb.googleapis.com, v1 and v1beta). The API shares the /v1/ prefix with
// the other regional services and uses clusters/instances/users/backups/
// operations under projects/{project}/locations/{location}; the codec owns the
// path grammar for both published versions.
type AlloyDBCodec struct {
	Service string
}

func (c *AlloyDBCodec) ServiceName() string { return c.Service }

func (c *AlloyDBCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	seg := splitEscaped(r.URL.EscapedPath())
	pi := -1
	for i, s := range seg {
		if s == "projects" {
			pi = i
			break
		}
	}
	if pi < 0 || pi+1 >= len(seg) {
		return nil, model.NewProviderError("InvalidRequest", "missing project in resource path", 404)
	}

	nr := &model.NormalizedRequest{Service: c.Service, Params: map[string]any{}, Raw: r}
	queryToParams(r, nr.Params)
	apiVersion := "v1"
	for _, s := range seg[:pi] {
		if s == "v1beta" {
			apiVersion = "v1beta"
		}
	}
	nr.Params["apiVersion"] = apiVersion
	nr.Params["project"] = seg[pi+1]
	m, err := parseJSON(body)
	if err != nil {
		return nil, model.NewProviderError("InvalidRequest", "malformed JSON body", 400)
	}
	if m != nil {
		nr.Params["body"] = m
	}

	rest := seg[pi+2:]
	custom := ""
	if len(rest) > 0 {
		last := rest[len(rest)-1]
		if i := strings.IndexByte(last, ':'); i >= 0 {
			custom = last[i+1:]
			rest[len(rest)-1] = last[:i]
		}
	}
	if len(rest) > 0 {
		nr.Params["name"] = strings.Join(rest, "/")
	}
	nr.Action = alloyDBAction(rest, r.Method, custom, nr)
	if nr.Action == "" {
		return nil, model.NewProviderError("UnsupportedOperation", "unsupported operation", 501)
	}
	return nr, nil
}

// alloyDBClusterBodySignal reports whether a clusters request body carries a
// field unique to the AlloyDB Cluster shape, distinguishing it from the
// Managed Kafka and GKE cluster shapes that share the same URL.
func alloyDBClusterBodySignal(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return false
	}
	for _, key := range []string{
		"clusterType", "databaseVersion", "initialUser", "pscConfig",
		"automatedBackupPolicy", "continuousBackupConfig", "networkConfig",
		"network", "secondaryConfig", "encryptionConfig",
	} {
		if _, ok := m[key]; ok {
			return true
		}
	}
	return false
}

func alloyDBAction(rest []string, method, custom string, nr *model.NormalizedRequest) string {
	if len(rest) == 0 {
		return "Unimplemented"
	}
	if rest[0] != "locations" {
		return "Unimplemented"
	}
	if len(rest) == 1 {
		if method == http.MethodGet {
			return "ListLocations"
		}
		return "Unimplemented"
	}
	location := rest[1]
	if location == "" {
		return ""
	}
	nr.Params["location"] = location
	if len(rest) == 2 {
		if method == http.MethodGet && custom == "" {
			return "GetLocation"
		}
		return "Unimplemented"
	}
	tail := rest[2:]
	switch tail[0] {
	case "clusters":
		return alloyDBClustersAction(tail[1:], method, custom, nr)
	case "backups":
		return alloyDBBackupsAction(tail[1:], method, custom, nr)
	case "operations":
		return alloyDBOperationsAction(tail[1:], method, custom, nr)
	case "supportedDatabaseFlags":
		return "Unimplemented"
	}
	return "Unimplemented"
}

func alloyDBClustersAction(args []string, method, custom string, nr *model.NormalizedRequest) string {
	if len(args) == 0 {
		if custom == "createsecondary" && method == http.MethodPost {
			nr.Params["createSecondary"] = true
			return "CreateCluster"
		}
		if custom != "" {
			return "Unimplemented"
		}
		switch method {
		case http.MethodGet:
			return "ListClusters"
		case http.MethodPost:
			return "CreateCluster"
		}
		return "Unimplemented"
	}
	cluster := args[0]
	if cluster == "" {
		return ""
	}
	nr.Params["cluster"] = cluster
	if len(args) == 1 {
		if custom != "" {
			// upgrade / promote / switchover / export / import are out of scope.
			return "Unimplemented"
		}
		switch method {
		case http.MethodGet:
			return "GetCluster"
		case http.MethodPatch:
			return "UpdateCluster"
		case http.MethodDelete:
			return "DeleteCluster"
		}
		return "Unimplemented"
	}
	switch args[1] {
	case "instances":
		return alloyDBInstancesAction(args[2:], method, custom, nr)
	case "users":
		return alloyDBUsersAction(args[2:], method, custom, nr)
	case "backups":
		return alloyDBBackupsAction(args[2:], method, custom, nr)
	case "connectionInfo":
		return "Unimplemented"
	}
	return "Unimplemented"
}

func alloyDBInstancesAction(args []string, method, custom string, nr *model.NormalizedRequest) string {
	if len(args) == 0 {
		if custom == "createsecondary" && method == http.MethodPost {
			nr.Params["createSecondary"] = true
			return "CreateInstance"
		}
		if custom != "" {
			return "Unimplemented"
		}
		switch method {
		case http.MethodGet:
			return "ListInstances"
		case http.MethodPost:
			return "CreateInstance"
		}
		return "Unimplemented"
	}
	instance := args[0]
	if instance == "" {
		return ""
	}
	nr.Params["instance"] = instance
	if len(args) == 1 && custom == "" {
		switch method {
		case http.MethodGet:
			return "GetInstance"
		case http.MethodPatch:
			return "UpdateInstance"
		case http.MethodDelete:
			return "DeleteInstance"
		}
	}
	return "Unimplemented"
}

func alloyDBUsersAction(args []string, method, custom string, nr *model.NormalizedRequest) string {
	if len(args) == 0 {
		if custom != "" {
			return "Unimplemented"
		}
		switch method {
		case http.MethodGet:
			return "ListUsers"
		case http.MethodPost:
			return "CreateUser"
		}
		return "Unimplemented"
	}
	user := args[0]
	if user == "" {
		return ""
	}
	nr.Params["user"] = user
	if len(args) == 1 && custom == "" {
		switch method {
		case http.MethodGet:
			return "GetUser"
		case http.MethodPatch:
			return "UpdateUser"
		case http.MethodDelete:
			return "DeleteUser"
		}
	}
	return "Unimplemented"
}

func alloyDBBackupsAction(args []string, method, custom string, nr *model.NormalizedRequest) string {
	if len(args) == 0 {
		if custom != "" {
			return "Unimplemented"
		}
		if method == http.MethodGet {
			return "ListBackups"
		}
		return "Unimplemented"
	}
	backup := args[0]
	if backup == "" {
		return ""
	}
	nr.Params["backup"] = backup
	if len(args) == 1 && custom == "" && method == http.MethodGet {
		return "GetBackup"
	}
	return "Unimplemented"
}

func alloyDBOperationsAction(args []string, method, custom string, nr *model.NormalizedRequest) string {
	if len(args) == 0 {
		if custom != "" {
			return "Unimplemented"
		}
		if method == http.MethodGet {
			return "ListOperations"
		}
		return "Unimplemented"
	}
	op := args[0]
	if op == "" {
		return ""
	}
	nr.Params["operation"] = op
	if len(args) == 1 {
		if custom == "cancel" && method == http.MethodPost {
			return "Unimplemented"
		}
		if custom != "" {
			return "Unimplemented"
		}
		switch method {
		case http.MethodGet:
			return "GetOperation"
		case http.MethodDelete:
			return "DeleteOperation"
		}
	}
	return "Unimplemented"
}

// Encode serialises a provider response as JSON.
func (c *AlloyDBCodec) Encode(nr *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	status := resp.HTTPStatus
	if status == 0 {
		status = http.StatusOK
	}
	headers := http.Header{}
	headers.Set("Content-Type", "application/json; charset=UTF-8")
	if raw, ok := resp.Data[wire.RawJSONKey].(json.RawMessage); ok {
		return status, headers, raw
	}
	out, err := json.Marshal(resp.Data)
	if err != nil {
		return http.StatusInternalServerError, headers, []byte(`{"error":{"code":500,"message":"encode failure","status":"INTERNAL"}}`)
	}
	return status, headers, out
}

// EncodeError serialises a ProviderError as a GCP error envelope.
func (c *AlloyDBCodec) EncodeError(nr *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	status := perr.HTTPStatus
	if status == 0 {
		status = http.StatusInternalServerError
	}
	headers := http.Header{}
	headers.Set("Content-Type", "application/json; charset=UTF-8")
	statusStr, _ := gcperr.Resolve(perr)
	errObj := map[string]any{
		"code":    status,
		"message": perr.Message,
		"status":  statusStr,
	}
	if details := gcpErrorDetails(perr.Details); len(details) > 0 {
		errObj["details"] = details
	}
	env := map[string]any{"error": errObj}
	out, _ := json.Marshal(env)
	return status, headers, out
}
