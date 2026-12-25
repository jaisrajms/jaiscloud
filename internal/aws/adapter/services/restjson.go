package services

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"
)

// restJSONTimestampFields lists, per REST-JSON service, the response members
// whose service-model shape is a timestamp with the restJson1 default
// timestampFormat (epoch seconds encoded as a JSON number). The AWS CLI
// tolerates ISO-8601 strings in these positions, but the AWS SDK for Go v2
// rejects them while decoding typed timestamp fields.
//
// The table is keyed by SigV4 service name and wire member name and is derived
// from the public service models:
//   - EKS, API Gateway, Backup, GuardDuty, Resource Groups, Lake Formation and
//     Account declare unix-timestamp members.
//   - EMR Containers declares timestampFormat "iso8601" on every timestamp
//     member, so its strings must stay ISO-8601 and it has no entry here.
//   - Lambda mixes both: its Timestamp shape is a string, while its Date shape
//     is epoch seconds. LastModified exists in both shapes, so the encoder
//     leaves Lambda's LastModified string form untouched; the Lambda provider
//     already formats its Date-shaped members numerically.
//
// Members that the providers already encode as JSON numbers are unaffected;
// the encoder only rewrites values that still arrive as RFC3339 strings.
var restJSONTimestampFields = map[string]map[string]struct{}{
	"eks": fieldSet(
		"activatedAt", "activationExpiry", "associatedAt", "createdAt",
		"effectiveDate", "endOfExtendedSupportDate", "endOfStandardSupportDate",
		"endedAt", "expirationDate", "finalAutoActivation", "firstAutoActivation",
		"lastRefreshTime", "lastRequestTime", "lastTransitionTime", "modifiedAt",
		"notAfter", "notBefore", "releaseDate", "startedAt",
	),
	"apigateway": fieldSet(
		"certificateUploadDate", "createdDate", "expirationDate", "lastUpdatedDate",
	),
	"backup": fieldSet(
		"ApprovalDate", "BackupCreationDate", "ByCompleteAfter", "ByCompleteBefore",
		"CancellationDate", "CompletionDate", "CompletionTime", "ContinuousScanEndTime",
		"ContinuousScanStartTime", "CreationAfter", "CreationBefore", "CreationDate",
		"CreationTime", "DeleteAt", "DeletionDate", "EndTime", "ExecutionTime",
		"ExpectedCompletionDate", "ExpiryDate", "FromDate", "IndexCompletionDate",
		"IndexCreationDate", "IndexDeletionDate", "InitiationDate", "LastAttemptedExecutionTime",
		"LastBackupTime", "LastComputed", "LastExecutionDate", "LastExecutionTime",
		"LastRestoreTime", "LastScanJobTime", "LastScanTimestamp", "LastSuccessfulExecutionTime",
		"LastUpdateTime", "LastUpdatedTime", "LatestRestoreJobCreationDate",
		"LatestRestoreRecoveryPointCreationDate", "LockDate", "MoveToColdStorageAt",
		"RecoveryPointCreationDate", "RetainRecordUntil", "ScanEndTime", "StartBy",
		"StartTime", "ToDate", "UpdateTime", "completeAfter", "completeBefore",
		"createdAfter", "createdBefore", "recoveryPointCreationDateAfter",
		"recoveryPointCreationDateBefore",
	),
	"guardduty": fieldSet(
		"createdAt", "createdTime", "date", "endTime", "firstSeenAt",
		"lastGeneratedAt", "lastModifiedAt", "lastSeenAt", "modifiedAt",
		"scanCompletedAt", "scanEndTime", "scanStartTime", "scanStartedAt",
		"startTime", "startedAt", "updatedAt",
	),
	"lambda": fieldSet(
		"EndTimestamp", "EventTimestamp", "NextAttemptTimestamp",
		"ScheduledEndTimestamp", "StartTimestamp", "StartingPositionTimestamp",
		"StopTimestamp",
	),
	"resource-groups": fieldSet("CreatedAt", "UpdatedAt"),
	"lakeformation":   fieldSet("Expiration", "LastModified", "LastUpdated", "QueryAsOfTime", "QueryStartTime", "TransactionEndTime", "TransactionStartTime"),
	"account":         fieldSet("UpdatedAt"),
}

func fieldSet(names ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return set
}

// marshalRESTJSON encodes a provider response for a REST-JSON service,
// converting model-declared unix-timestamp members that are still RFC3339
// strings into epoch-seconds JSON numbers. Responses already using numbers are
// emitted byte-for-byte as json.Marshal produced them.
func marshalRESTJSON(service string, data any) ([]byte, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	fields := restJSONTimestampFields[service]
	if len(fields) == 0 || data == nil {
		return raw, nil
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return raw, nil
	}
	converted, changed := convertRESTJSONTimestamps(decoded, fields)
	if !changed {
		return raw, nil
	}
	return json.Marshal(converted)
}

func convertRESTJSONTimestamps(v any, fields map[string]struct{}) (any, bool) {
	switch node := v.(type) {
	case map[string]any:
		changed := false
		for key, value := range node {
			if _, ok := fields[key]; ok {
				if s, ok := value.(string); ok {
					if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
						node[key] = restJSONEpochSeconds(t)
						changed = true
						continue
					}
				}
			}
			next, ok := convertRESTJSONTimestamps(value, fields)
			node[key] = next
			changed = changed || ok
		}
		return node, changed
	case []any:
		changed := false
		for i, item := range node {
			next, ok := convertRESTJSONTimestamps(item, fields)
			node[i] = next
			changed = changed || ok
		}
		return node, changed
	default:
		return v, false
	}
}

func restJSONEpochSeconds(t time.Time) float64 {
	return float64(t.UnixMilli()) / 1e3
}

// restJSONErrorHeaders builds the REST-JSON error response headers. SDKs map
// the modelled error code from X-Amzn-ErrorType before falling back to the
// JSON body.
func restJSONErrorHeaders(code string) http.Header {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	if code != "" {
		h.Set("x-amzn-ErrorType", code)
	}
	return h
}
