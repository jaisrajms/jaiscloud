// Package cloudsqlui serves the Cloud SQL Admin console UI API.
//
// Handlers call the Cloud SQL provider directly (in-process) rather than over
// the wire, like the Compute Engine and Managed Kafka consoles. Cloud SQL is
// metadata-only in the emulator: instances, databases, users, client SSL
// certificates, and the operations they record are stored records, so the
// console mirrors that control-plane surface and never pretends to run SQL.
package cloudsqlui

// IPAddress is one Cloud SQL instance IP address.
type IPAddress struct {
	Type      string `json:"type,omitempty"`
	IPAddress string `json:"ipAddress,omitempty"`
}

// Instance is the console rendering of a Cloud SQL instance.
type Instance struct {
	Name                       string         `json:"name"`
	Project                    string         `json:"project,omitempty"`
	Region                     string         `json:"region,omitempty"`
	DatabaseVersion            string         `json:"databaseVersion,omitempty"`
	State                      string         `json:"state,omitempty"`
	InstanceType               string         `json:"instanceType,omitempty"`
	BackendType                string         `json:"backendType,omitempty"`
	Tier                       string         `json:"tier,omitempty"`
	DataDiskSizeGb             string         `json:"dataDiskSizeGb,omitempty"`
	AvailabilityType           string         `json:"availabilityType,omitempty"`
	ConnectionName             string         `json:"connectionName,omitempty"`
	ServiceAccountEmailAddress string         `json:"serviceAccountEmailAddress,omitempty"`
	CreateTime                 string         `json:"createTime,omitempty"`
	GceZone                    string         `json:"gceZone,omitempty"`
	SelfLink                   string         `json:"selfLink,omitempty"`
	Etag                       string         `json:"etag,omitempty"`
	DatabaseInstalledVersion   string         `json:"databaseInstalledVersion,omitempty"`
	IPAddresses                []IPAddress    `json:"ipAddresses,omitempty"`
	Settings                   map[string]any `json:"settings,omitempty"`
	ServerCaCert               map[string]any `json:"serverCaCert,omitempty"`
}

// ListInstancesResponse is the response for GET /instances.
type ListInstancesResponse struct {
	Instances []Instance `json:"instances"`
	Total     int        `json:"total"`
}

// Database is the console rendering of a Cloud SQL database.
type Database struct {
	Name      string `json:"name"`
	Instance  string `json:"instance,omitempty"`
	Project   string `json:"project,omitempty"`
	Charset   string `json:"charset,omitempty"`
	Collation string `json:"collation,omitempty"`
	SelfLink  string `json:"selfLink,omitempty"`
}

// ListDatabasesResponse is the response for GET /instances/{instance}/databases.
type ListDatabasesResponse struct {
	Databases []Database `json:"databases"`
	Total     int        `json:"total"`
}

// DatabaseWriteInput is the console's database create/update body.
type DatabaseWriteInput struct {
	Name      string `json:"name"`
	Charset   string `json:"charset,omitempty"`
	Collation string `json:"collation,omitempty"`
}

// User is the console rendering of a Cloud SQL user. Passwords are accepted on
// write but never stored or echoed, matching the provider.
type User struct {
	Name                 string         `json:"name"`
	Host                 string         `json:"host,omitempty"`
	Type                 string         `json:"type,omitempty"`
	Instance             string         `json:"instance,omitempty"`
	Project              string         `json:"project,omitempty"`
	DualPasswordType     string         `json:"dualPasswordType,omitempty"`
	PasswordPolicy       map[string]any `json:"passwordPolicy,omitempty"`
	SQLServerUserDetails map[string]any `json:"sqlserverUserDetails,omitempty"`
}

// ListUsersResponse is the response for GET /instances/{instance}/users.
type ListUsersResponse struct {
	Users []User `json:"users"`
	Total int    `json:"total"`
}

// UserWriteInput is the console's user create/update body.
type UserWriteInput struct {
	Name           string         `json:"name"`
	Host           string         `json:"host,omitempty"`
	Password       string         `json:"password,omitempty"`
	Type           string         `json:"type,omitempty"`
	PasswordPolicy map[string]any `json:"passwordPolicy,omitempty"`
}

// SslCert is the list/read view of a client SSL certificate.
type SslCert struct {
	CommonName       string `json:"commonName,omitempty"`
	Cert             string `json:"cert,omitempty"`
	CertSerialNumber string `json:"certSerialNumber,omitempty"`
	Sha1Fingerprint  string `json:"sha1Fingerprint,omitempty"`
	CreateTime       string `json:"createTime,omitempty"`
	ExpirationTime   string `json:"expirationTime,omitempty"`
	SelfLink         string `json:"selfLink,omitempty"`
}

// ListSslCertsResponse is the response for GET /instances/{instance}/sslCerts.
type ListSslCertsResponse struct {
	Certs []SslCert `json:"certs"`
	Total int       `json:"total"`
}

// ClientCertInsert is the one-time certificate material returned by create.
type ClientCertInsert struct {
	CertInfo       SslCert `json:"certInfo"`
	CertPrivateKey string  `json:"certPrivateKey"`
}

// SslCertInsertResponse is the response for POST /instances/{instance}/sslCerts.
// CertPrivateKey is returned once, exactly like the wire API.
type SslCertInsertResponse struct {
	Operation    map[string]any   `json:"operation,omitempty"`
	ServerCaCert map[string]any   `json:"serverCaCert,omitempty"`
	ClientCert   ClientCertInsert `json:"clientCert"`
}

// Operation is the console rendering of a Cloud SQL operation.
type Operation struct {
	Name          string `json:"name,omitempty"`
	Kind          string `json:"kind,omitempty"`
	OperationType string `json:"operationType,omitempty"`
	Status        string `json:"status,omitempty"`
	TargetID      string `json:"targetId,omitempty"`
	TargetLink    string `json:"targetLink,omitempty"`
	TargetProject string `json:"targetProject,omitempty"`
	SelfLink      string `json:"selfLink,omitempty"`
	InsertTime    string `json:"insertTime,omitempty"`
	StartTime     string `json:"startTime,omitempty"`
	EndTime       string `json:"endTime,omitempty"`
	User          string `json:"user,omitempty"`
}

// ListOperationsResponse is the response for GET /operations.
type ListOperationsResponse struct {
	Operations []Operation `json:"operations"`
	Total      int         `json:"total"`
}

// Tier is one row of the static Cloud SQL machine-tier catalogue.
type Tier struct {
	Tier      string `json:"tier"`
	Region    string `json:"region,omitempty"`
	RAM       string `json:"ram,omitempty"`
	DiskQuota string `json:"diskQuota,omitempty"`
}

// ListTiersResponse is the response for GET /tiers.
type ListTiersResponse struct {
	Tiers []Tier `json:"tiers"`
	Total int    `json:"total"`
}
