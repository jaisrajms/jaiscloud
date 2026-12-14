package integration_test

// A3 — PostgreSQL persistence across a process restart.
//
// The PostgreSQL variant of TestA3RestartPersistsOptionalFieldsAndSettledState:
// the same optional-field and settled-state readback, but the server runs with a
// dedicated database in the Postgres instance the integration suite already
// uses. It is skipped unless JAISCLOUD_POSTGRES_ADMIN_DSN is set (the Makefile
// sets it for MODE=postgres).

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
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
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const a3TestDatabase = "jaiscloud_a3_restart"

// a3PostgresDSN returns the DSN of the scratch database, creating it (and
// dropping any previous copy) through the admin DSN.
func a3PostgresDSN(t *testing.T) string {
	t.Helper()
	admin := os.Getenv("JAISCLOUD_POSTGRES_ADMIN_DSN")
	if admin == "" {
		t.Skip("JAISCLOUD_POSTGRES_ADMIN_DSN not set; run make test-integration MODE=postgres")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin)
	require.NoError(t, err, "connect to the admin database")
	defer conn.Close(ctx)

	_, err = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+a3TestDatabase+" WITH (FORCE)")
	require.NoError(t, err, "drop the scratch database")
	_, err = conn.Exec(ctx, "CREATE DATABASE "+a3TestDatabase)
	require.NoError(t, err, "create the scratch database")

	u, err := url.Parse(admin)
	require.NoError(t, err)
	u.Path = "/" + a3TestDatabase
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), admin)
		if err != nil {
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+a3TestDatabase+" WITH (FORCE)")
	})
	return u.String()
}

// restartStartServerDSN starts jaiscloud-aws against a PostgreSQL DSN.
func restartStartServerDSN(t *testing.T, binary, dsn, instanceID string, port int) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(binary, "start", "--dsn", dsn)
	cmd.Env = append(os.Environ(),
		fmt.Sprintf("JAISCLOUD_PORT=%d", port),
		fmt.Sprintf("JAISCLOUD_INSTANCE_ID=%s", instanceID),
		"JAISCLOUD_LOG_LEVEL=warn",
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start(), "start jaiscloud-aws (postgres)")
	return cmd
}

func TestA3RestartPersistsOptionalFieldsPostgres(t *testing.T) {
	binary := restartFindBinary(t)
	dsn := a3PostgresDSN(t)
	instanceID := fmt.Sprintf("test-a3-pg-%d", restartFreePort(t))
	port := restartFreePort(t)
	endpoint := fmt.Sprintf("http://localhost:%d", port)
	t.Cleanup(func() {
		os.RemoveAll("/tmp/jaiscloud-" + instanceID)
	})

	ctx := context.Background()
	cmd1 := restartStartServerDSN(t, binary, dsn, instanceID, port)
	restartWaitReady(t, endpoint)
	c := a3NewClients(endpoint)

	_, err := c.lambda.CreateFunction(ctx, &lambdasvc.CreateFunctionInput{
		FunctionName: aws.String("a3-pg-fn"),
		Runtime:      lambdatypes.RuntimePython312,
		Role:         aws.String("arn:aws:iam::000000000000:role/a3-pg-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("zip")},
		Description:  aws.String("a3-pg-description"),
		Timeout:      aws.Int32(17),
		Environment:  &lambdatypes.Environment{Variables: map[string]string{"PG_ENV": "pg-value"}},
	})
	require.NoError(t, err)

	_, err = c.events.CreateArchive(ctx, &ebsvc.CreateArchiveInput{
		ArchiveName:    aws.String("a3-pg-archive"),
		EventSourceArn: aws.String("arn:aws:events:us-east-1:000000000000:event-bus/default"),
		Description:    aws.String("a3-pg-archive-description"),
	})
	require.NoError(t, err)

	_, err = c.rds.CreateDBCluster(ctx, &rdssvc.CreateDBClusterInput{
		DBClusterIdentifier:         aws.String("a3-pg-cluster"),
		Engine:                      aws.String("aurora-postgresql"),
		EnableCloudwatchLogsExports: []string{"error", "slowquery"},
	})
	require.NoError(t, err)
	_, err = c.rds.ModifyDBCluster(ctx, &rdssvc.ModifyDBClusterInput{
		DBClusterIdentifier: aws.String("a3-pg-cluster"),
		CloudwatchLogsExportConfiguration: &rdstypes.CloudwatchLogsExportConfiguration{
			DisableLogTypes: []string{"slowquery"},
		},
	})
	require.NoError(t, err)

	zone, err := c.route53.CreateHostedZone(ctx, &route53svc.CreateHostedZoneInput{
		Name:            aws.String("a3-pg.example.com"),
		CallerReference: aws.String("a3-pg-ref"),
		HostedZoneConfig: &route53types.HostedZoneConfig{
			Comment: aws.String("a3-pg-zone-comment"),
		},
	})
	require.NoError(t, err)

	role, err := c.iam.CreateRole(ctx, &iamsvc.CreateRoleInput{
		RoleName:                 aws.String("a3-pg-role"),
		AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Path:                     aws.String("/a3pg/"),
	})
	require.NoError(t, err)
	require.Equal(t, "arn:aws:iam::000000000000:role/a3pg/a3-pg-role", aws.ToString(role.Role.Arn))

	restartStopServer(t, cmd1)

	cmd2 := restartStartServerDSN(t, binary, dsn, instanceID, port)
	restartWaitReady(t, endpoint)
	defer restartStopServer(t, cmd2)
	c = a3NewClients(endpoint)

	fn, err := c.lambda.GetFunctionConfiguration(ctx, &lambdasvc.GetFunctionConfigurationInput{
		FunctionName: aws.String("a3-pg-fn"),
	})
	require.NoError(t, err)
	assert.Equal(t, "a3-pg-description", aws.ToString(fn.Description))
	assert.Equal(t, int32(17), aws.ToInt32(fn.Timeout))
	assert.Equal(t, "pg-value", fn.Environment.Variables["PG_ENV"])
	assert.Equal(t, lambdatypes.LastUpdateStatusSuccessful, fn.LastUpdateStatus)

	arch, err := c.events.DescribeArchive(ctx, &ebsvc.DescribeArchiveInput{
		ArchiveName: aws.String("a3-pg-archive"),
	})
	require.NoError(t, err)
	assert.Equal(t, "a3-pg-archive-description", aws.ToString(arch.Description))

	clusters, err := c.rds.DescribeDBClusters(ctx, &rdssvc.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("a3-pg-cluster"),
	})
	require.NoError(t, err)
	require.Len(t, clusters.DBClusters, 1)
	assert.Equal(t, []string{"error"}, clusters.DBClusters[0].EnabledCloudwatchLogsExports)

	zoneOut, err := c.route53.GetHostedZone(ctx, &route53svc.GetHostedZoneInput{Id: zone.HostedZone.Id})
	require.NoError(t, err)
	assert.Equal(t, "a3-pg-zone-comment", aws.ToString(zoneOut.HostedZone.Config.Comment))

	gotRole, err := c.iam.GetRole(ctx, &iamsvc.GetRoleInput{RoleName: aws.String("a3-pg-role")})
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam::000000000000:role/a3pg/a3-pg-role", aws.ToString(gotRole.Role.Arn))
}
