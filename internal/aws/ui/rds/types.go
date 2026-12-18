package rdsui

// DBInstance is an RDS database instance.
type DBInstance struct {
	ID                 string `json:"id"`
	Status             string `json:"status,omitempty"`
	Engine             string `json:"engine,omitempty"`
	EngineVersion      string `json:"engineVersion,omitempty"`
	Class              string `json:"class,omitempty"`
	Endpoint           string `json:"endpoint,omitempty"`
	Port               int    `json:"port,omitempty"`
	ARN                string `json:"arn,omitempty"`
	AllocatedStorage   int    `json:"allocatedStorage,omitempty"`
	MultiAZ            bool   `json:"multiAZ,omitempty"`
	PubliclyAccessible bool   `json:"publiclyAccessible,omitempty"`
	AvailabilityZone   string `json:"availabilityZone,omitempty"`
	DBName             string `json:"dbName,omitempty"`
	MasterUsername     string `json:"masterUsername,omitempty"`
	StorageType        string `json:"storageType,omitempty"`
	StorageEncrypted   bool   `json:"storageEncrypted,omitempty"`
	DeletionProtection bool   `json:"deletionProtection,omitempty"`
	SubnetGroup        string `json:"subnetGroup,omitempty"`
	ParameterGroup     string `json:"parameterGroup,omitempty"`
	OptionGroup        string `json:"optionGroup,omitempty"`
}

// ListDBInstancesResponse is returned by GET /instances.
type ListDBInstancesResponse struct {
	Items []DBInstance `json:"items"`
	Total int          `json:"total"`
}
