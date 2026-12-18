// Package alloydbui serves the AlloyDB Admin console UI API.
//
// Handlers call the AlloyDB provider directly (in-process) rather than over the
// wire, like the Cloud SQL and Compute Engine consoles. AlloyDB is metadata-only
// in the emulator: clusters, instances, users, and the operations they record
// are stored records, so the console mirrors that control-plane surface and
// never pretends to run PostgreSQL.
package alloydbui

// Cluster is the console rendering of an AlloyDB cluster.
type Cluster struct {
	Name                   string            `json:"name"`
	ClusterID              string            `json:"clusterId,omitempty"`
	Project                string            `json:"project,omitempty"`
	Location               string            `json:"location,omitempty"`
	DisplayName            string            `json:"displayName,omitempty"`
	State                  string            `json:"state,omitempty"`
	ClusterType            string            `json:"clusterType,omitempty"`
	DatabaseVersion        string            `json:"databaseVersion,omitempty"`
	UID                    string            `json:"uid,omitempty"`
	Etag                   string            `json:"etag,omitempty"`
	Labels                 map[string]string `json:"labels,omitempty"`
	Annotations            map[string]string `json:"annotations,omitempty"`
	NetworkConfig          map[string]any    `json:"networkConfig,omitempty"`
	EncryptionConfig       map[string]any    `json:"encryptionConfig,omitempty"`
	EncryptionInfo         map[string]any    `json:"encryptionInfo,omitempty"`
	ContinuousBackupConfig map[string]any    `json:"continuousBackupConfig,omitempty"`
	ContinuousBackupInfo   map[string]any    `json:"continuousBackupInfo,omitempty"`
	AutomatedBackupPolicy  map[string]any    `json:"automatedBackupPolicy,omitempty"`
	PscConfig              map[string]any    `json:"pscConfig,omitempty"`
	CreateTime             string            `json:"createTime,omitempty"`
	UpdateTime             string            `json:"updateTime,omitempty"`
}

// ListClustersResponse is the response for GET /clusters.
type ListClustersResponse struct {
	Clusters []Cluster `json:"clusters"`
	Total    int       `json:"total"`
}

// InitialUserInput is the input-only initialUser accepted on cluster create.
// The password is never stored or echoed by the provider.
type InitialUserInput struct {
	User     string `json:"user,omitempty"`
	Password string `json:"password,omitempty"`
}

// ClusterWriteInput is the console's cluster create/update body.
type ClusterWriteInput struct {
	ClusterID       string            `json:"clusterId,omitempty"`
	Location        string            `json:"location,omitempty"`
	DisplayName     string            `json:"displayName,omitempty"`
	ClusterType     string            `json:"clusterType,omitempty"`
	DatabaseVersion string            `json:"databaseVersion,omitempty"`
	Network         string            `json:"network,omitempty"`
	InitialUser     *InitialUserInput `json:"initialUser,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
	Annotations     map[string]string `json:"annotations,omitempty"`
	UpdateMask      string            `json:"updateMask,omitempty"`
}

// Instance is the console rendering of an AlloyDB instance.
type Instance struct {
	Name                      string           `json:"name"`
	InstanceID                string           `json:"instanceId,omitempty"`
	ClusterID                 string           `json:"clusterId,omitempty"`
	Project                   string           `json:"project,omitempty"`
	Location                  string           `json:"location,omitempty"`
	DisplayName               string           `json:"displayName,omitempty"`
	State                     string           `json:"state,omitempty"`
	InstanceType              string           `json:"instanceType,omitempty"`
	AvailabilityType          string           `json:"availabilityType,omitempty"`
	ActivationPolicy          string           `json:"activationPolicy,omitempty"`
	MachineConfig             map[string]any   `json:"machineConfig,omitempty"`
	NetworkConfig             map[string]any   `json:"networkConfig,omitempty"`
	PscInstanceConfig         map[string]any   `json:"pscInstanceConfig,omitempty"`
	ReadPoolConfig            map[string]any   `json:"readPoolConfig,omitempty"`
	DatabaseFlags             []map[string]any `json:"databaseFlags,omitempty"`
	QueryInsightsConfig       map[string]any   `json:"queryInsightsConfig,omitempty"`
	ObservabilityConfig       map[string]any   `json:"observabilityConfig,omitempty"`
	ClientConnectionConfig    map[string]any   `json:"clientConnectionConfig,omitempty"`
	IPAddress                 string           `json:"ipAddress,omitempty"`
	PublicIPAddress           string           `json:"publicIpAddress,omitempty"`
	OutboundPublicIPAddresses []string         `json:"outboundPublicIpAddresses,omitempty"`
	UID                       string           `json:"uid,omitempty"`
	Etag                      string           `json:"etag,omitempty"`
	CreateTime                string           `json:"createTime,omitempty"`
	UpdateTime                string           `json:"updateTime,omitempty"`
}

// ListInstancesResponse is the response for GET /clusters/{location}/{cluster}/instances.
type ListInstancesResponse struct {
	Instances []Instance `json:"instances"`
	Total     int        `json:"total"`
}

// InstanceWriteInput is the console's instance create/update body.
type InstanceWriteInput struct {
	InstanceID             string           `json:"instanceId,omitempty"`
	DisplayName            string           `json:"displayName,omitempty"`
	InstanceType           string           `json:"instanceType,omitempty"`
	AvailabilityType       string           `json:"availabilityType,omitempty"`
	ActivationPolicy       string           `json:"activationPolicy,omitempty"`
	MachineConfig          map[string]any   `json:"machineConfig,omitempty"`
	NetworkConfig          map[string]any   `json:"networkConfig,omitempty"`
	PscInstanceConfig      map[string]any   `json:"pscInstanceConfig,omitempty"`
	ReadPoolConfig         map[string]any   `json:"readPoolConfig,omitempty"`
	DatabaseFlags          []map[string]any `json:"databaseFlags,omitempty"`
	ClientConnectionConfig map[string]any   `json:"clientConnectionConfig,omitempty"`
	UpdateMask             string           `json:"updateMask,omitempty"`
}

// User is the console rendering of an AlloyDB user. Passwords are accepted on
// write but never stored or echoed, matching the provider.
type User struct {
	Name          string   `json:"name"`
	UserID        string   `json:"userId,omitempty"`
	ClusterID     string   `json:"clusterId,omitempty"`
	Project       string   `json:"project,omitempty"`
	Location      string   `json:"location,omitempty"`
	UserType      string   `json:"userType,omitempty"`
	DatabaseRoles []string `json:"databaseRoles,omitempty"`
}

// ListUsersResponse is the response for GET /clusters/{location}/{cluster}/users.
type ListUsersResponse struct {
	Users []User `json:"users"`
	Total int    `json:"total"`
}

// UserWriteInput is the console's user create/update body.
type UserWriteInput struct {
	UserID        string   `json:"userId,omitempty"`
	UserType      string   `json:"userType,omitempty"`
	DatabaseRoles []string `json:"databaseRoles,omitempty"`
	Password      string   `json:"password,omitempty"`
	UpdateMask    string   `json:"updateMask,omitempty"`
}

// Operation is the console rendering of an AlloyDB long-running operation.
type Operation struct {
	Name       string         `json:"name"`
	Project    string         `json:"project,omitempty"`
	Location   string         `json:"location,omitempty"`
	Verb       string         `json:"verb,omitempty"`
	Target     string         `json:"target,omitempty"`
	Done       bool           `json:"done"`
	CreateTime string         `json:"createTime,omitempty"`
	EndTime    string         `json:"endTime,omitempty"`
	Error      map[string]any `json:"error,omitempty"`
}

// ListOperationsResponse is the response for GET /operations.
type ListOperationsResponse struct {
	Operations []Operation `json:"operations"`
	Total      int         `json:"total"`
}

// Location is one AlloyDB region advertised by the provider.
type Location struct {
	Name        string `json:"name,omitempty"`
	LocationID  string `json:"locationId"`
	DisplayName string `json:"displayName,omitempty"`
}

// ListLocationsResponse is the response for GET /locations.
type ListLocationsResponse struct {
	Locations []Location `json:"locations"`
	Total     int        `json:"total"`
}
