package integration_test

// A3 — persistence across a process restart with a state.json probe.
//
// The test creates resources whose optional fields and settled state must
// survive: a Lambda configuration (Description, Environment, Timeout), an
// EventBridge archive (Description), an RDS cluster whose CloudWatch log
// exports were enabled and then partly disabled, a Route53 zone comment and an
// IAM role path. It stops the server (which writes state.json), asserts the
// values are in that file, restarts from the same data directory and re-reads
// every field.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ebsvc "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	iamsvc "github.com/aws/aws-sdk-go-v2/service/iam"
	lambdasvc "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	rdssvc "github.com/aws/aws-sdk-go-v2/service/rds"
	rdstypes "github.com/aws/aws-sdk-go-v2/service/rds/types"
	route53svc "github.com/aws/aws-sdk-go-v2/service/route53"
	route53types "github.com/aws/aws-sdk-go-v2/service/route53/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type a3Clients struct {
	lambda  *lambdasvc.Client
	events  *ebsvc.Client
	rds     *rdssvc.Client
	route53 *route53svc.Client
	iam     *iamsvc.Client
}

func a3NewClients(endpoint string) a3Clients {
	cfg := restartBaseCfg()
	return a3Clients{
		lambda: lambdasvc.NewFromConfig(cfg, func(o *lambdasvc.Options) { o.BaseEndpoint = aws.String(endpoint) }),
		events: ebsvc.NewFromConfig(cfg, func(o *ebsvc.Options) { o.BaseEndpoint = aws.String(endpoint) }),
		rds:    rdssvc.NewFromConfig(cfg, func(o *rdssvc.Options) { o.BaseEndpoint = aws.String(endpoint) }),
		route53: route53svc.NewFromConfig(cfg, func(o *route53svc.Options) {
			o.BaseEndpoint = aws.String(endpoint)
		}),
		iam: iamsvc.NewFromConfig(cfg, func(o *iamsvc.Options) { o.BaseEndpoint = aws.String(endpoint) }),
	}
}

func TestA3RestartPersistsOptionalFieldsAndSettledState(t *testing.T) {
	binary := restartFindBinary(t)
	dataDir := t.TempDir()
	instanceID := fmt.Sprintf("test-a3-restart-%d", restartFreePort(t))
	port := restartFreePort(t)
	endpoint := fmt.Sprintf("http://localhost:%d", port)
	t.Cleanup(func() { os.RemoveAll(filepath.Join(os.TempDir(), "jaiscloud-"+instanceID)) })

	ctx := context.Background()
	cmd1 := restartStartServer(t, binary, dataDir, instanceID, port)
	restartWaitReady(t, endpoint)
	c := a3NewClients(endpoint)

	// Lambda: optional Description/Environment/Timeout, LastUpdateStatus settles.
	_, err := c.lambda.CreateFunction(ctx, &lambdasvc.CreateFunctionInput{
		FunctionName: aws.String("a3-persist-fn"),
		Runtime:      lambdatypes.RuntimePython312,
		Role:         aws.String("arn:aws:iam::000000000000:role/a3-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("zip")},
		Description:  aws.String("a3-persist-description"),
		Timeout:      aws.Int32(42),
		Environment: &lambdatypes.Environment{
			Variables: map[string]string{"A3_ENV": "a3-env-value"},
		},
	})
	require.NoError(t, err)

	// EventBridge archive with a Description.
	_, err = c.events.CreateArchive(ctx, &ebsvc.CreateArchiveInput{
		ArchiveName:    aws.String("a3-archive"),
		EventSourceArn: aws.String("arn:aws:events:us-east-1:000000000000:event-bus/default"),
		Description:    aws.String("a3-archive-description"),
	})
	require.NoError(t, err)

	// RDS cluster: enable two log types, then disable one (AC7) so both the
	// remaining value and the clear survive.
	_, err = c.rds.CreateDBCluster(ctx, &rdssvc.CreateDBClusterInput{
		DBClusterIdentifier:         aws.String("a3-cluster"),
		Engine:                      aws.String("aurora-postgresql"),
		EnableCloudwatchLogsExports: []string{"error", "slowquery"},
	})
	require.NoError(t, err)
	_, err = c.rds.ModifyDBCluster(ctx, &rdssvc.ModifyDBClusterInput{
		DBClusterIdentifier: aws.String("a3-cluster"),
		CloudwatchLogsExportConfiguration: &rdstypes.CloudwatchLogsExportConfiguration{
			DisableLogTypes: []string{"slowquery"},
		},
	})
	require.NoError(t, err)

	// Route53 zone with an updated comment.
	zone, err := c.route53.CreateHostedZone(ctx, &route53svc.CreateHostedZoneInput{
		Name:            aws.String("a3-restart.example.com"),
		CallerReference: aws.String("a3-restart-ref"),
		HostedZoneConfig: &route53types.HostedZoneConfig{
			Comment: aws.String("a3-zone-comment"),
		},
	})
	require.NoError(t, err)

	// IAM role with a non-root path.
	role, err := c.iam.CreateRole(ctx, &iamsvc.CreateRoleInput{
		RoleName:                 aws.String("a3-role"),
		AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Path:                     aws.String("/a3/"),
	})
	require.NoError(t, err)
	require.Equal(t, "arn:aws:iam::000000000000:role/a3/a3-role", aws.ToString(role.Role.Arn))

	restartStopServer(t, cmd1)

	// state.json must carry the values before the second server starts.
	raw, err := os.ReadFile(filepath.Join(dataDir, "state.json"))
	require.NoError(t, err, "state.json was not written on shutdown")
	state := string(raw)
	for _, needle := range []string{
		"a3-persist-description",
		"a3-env-value",
		"a3-archive-description",
		"a3-zone-comment",
		"a3-cluster",
	} {
		assert.True(t, strings.Contains(state, needle), "state.json is missing %q", needle)
	}

	cmd2 := restartStartServer(t, binary, dataDir, instanceID, port)
	restartWaitReady(t, endpoint)
	defer restartStopServer(t, cmd2)
	c = a3NewClients(endpoint)

	// Lambda readback is identical.
	fn, err := c.lambda.GetFunctionConfiguration(ctx, &lambdasvc.GetFunctionConfigurationInput{
		FunctionName: aws.String("a3-persist-fn"),
	})
	require.NoError(t, err)
	assert.Equal(t, "a3-persist-description", aws.ToString(fn.Description))
	assert.Equal(t, int32(42), aws.ToInt32(fn.Timeout))
	assert.Equal(t, "a3-env-value", fn.Environment.Variables["A3_ENV"])
	assert.Equal(t, lambdatypes.LastUpdateStatusSuccessful, fn.LastUpdateStatus, "status must settle to Successful")

	// EventBridge archive.
	arch, err := c.events.DescribeArchive(ctx, &ebsvc.DescribeArchiveInput{
		ArchiveName: aws.String("a3-archive"),
	})
	require.NoError(t, err)
	assert.Equal(t, "a3-archive-description", aws.ToString(arch.Description))

	// RDS: only the log type that was not disabled remains.
	clusters, err := c.rds.DescribeDBClusters(ctx, &rdssvc.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("a3-cluster"),
	})
	require.NoError(t, err)
	require.Len(t, clusters.DBClusters, 1)
	assert.Equal(t, []string{"error"}, clusters.DBClusters[0].EnabledCloudwatchLogsExports)

	// Route53 comment.
	zoneOut, err := c.route53.GetHostedZone(ctx, &route53svc.GetHostedZoneInput{
		Id: zone.HostedZone.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, "a3-zone-comment", aws.ToString(zoneOut.HostedZone.Config.Comment))

	// IAM path-bearing ARN.
	gotRole, err := c.iam.GetRole(ctx, &iamsvc.GetRoleInput{RoleName: aws.String("a3-role")})
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam::000000000000:role/a3/a3-role", aws.ToString(gotRole.Role.Arn))
	assert.Equal(t, "/a3/", aws.ToString(gotRole.Role.Path))
}
