package iamauth

// RegisterDefaultAdapters registers every service-owned REST/gRPC operation
// adapter on the registry. Service sessions add their adapter constructor
// calls here; every served operation must be mapped or explicitly recorded as
// known-unmapped.
func RegisterDefaultAdapters(reg *Registry, env *AdapterEnv) {
	if reg == nil {
		return
	}
	for _, a := range defaultAdapters(env) {
		if a != nil {
			reg.Register(a)
		}
	}
}

func defaultAdapters(env *AdapterEnv) []Adapter {
	_ = env
	return []Adapter{
		newStorageAdapter(),
		newKMSAdapter(),
		newSecretManagerAdapter(),
		newPubSubAdapter(),
		newIAMAdapter(),
		newIAMCredentialsAdapter(),
		newResourceManagerAdapter(),
		newRunAdapter(),
		newSchedulerAdapter(),
		newTasksAdapter(),
		newLoggingAdapter(),
		newMonitoringAdapter(),
		newDataprocAdapter(),
		newMetastoreAdapter(),
		newBigQueryAdapter(),
		newCloudDNSAdapter(),
		newEventarcAdapter(),
		newFunctionsAdapter(),
		newCloudBillingAdapter(),
		newServiceUsageAdapter(),
		newContainerAdapter(),
		newComputeAdapter(),
		newCloudSQLAdapter(),
		newAlloyDBAdapter(),
		newMemorystoreAdapter(),
		newFirestoreAdapter(),
		newDatastoreAdapter(),
		newWorkflowsAdapter(),
		newWorkflowExecutionsAdapter(),
		newManagedKafkaAdapter(),
		newIcebergAdapter(),
	}
}
