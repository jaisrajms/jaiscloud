// Package snapshotpolicy says what is data, rather than definition, among AWS
// resources for a resources-only export.
package snapshotpolicy

import "jaiscloud/internal/snapshottypes"

// Policy returns the AWS resources-only policy.
func Policy() snapshottypes.ResourcePolicy {
	drop := snapshottypes.ResourceRule{Drop: true}
	empty := func(paths ...string) snapshottypes.ResourceRule {
		return snapshottypes.ResourceRule{DataPaths: paths}
	}
	return snapshottypes.ResourcePolicy{
		CodeBuckets: []string{"lambda-code"},
		Records: map[string]snapshottypes.ResourceRule{
			// Runs, history and short-lived codes.
			"athena_query_execution":   drop,
			"cfn_stack_event":          drop,
			"cloudwatch_alarm_history": drop,
			"cognito_confirm_code":     drop,
			"cognito_reset_code":       drop,
			"eb_replay":                drop,
			"ecs_task":                 drop,
			"emrc_job_run":             drop,
			"glue_job_run":             drop,
			"iam_slr_deletion_tasks":   drop,
			"redshift_data_statement":  drop,
			// Services that keep definitions and contents in one record.
			"kinesis_state": empty("streams/*/Shards/*/Records", "iterators"),
			"logs_state":    empty("events/*/*", "queries", "export_tasks"),
			"sfn_state":     empty("executions"),
			"ecr_state":     empty("repos/*/Images"),
		},
	}
}
