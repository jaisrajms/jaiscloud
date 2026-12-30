package exportimport_test

// Behaviour under failure, concurrent traffic and large state.

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/persistence/archive/archivetest"
)

func rewriteEntries(t *testing.T, body []byte, mutate func([]archivetest.Entry) []archivetest.Entry) []byte {
	t.Helper()
	m, entries, err := archivetest.Read(body)
	require.NoError(t, err)
	out, err := archivetest.Write(m, mutate(entries))
	require.NoError(t, err)
	return out
}

// A store that fails to read its document fails after every resetter has run,
// yet the instance must come out as it went in.
func TestAWSFailedImportKeepsPreviousState(t *testing.T) {
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "aws", mode)
			checks := seedAllAWS(t, s, fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000))
			good, _ := s.export()
			broken := rewriteEntries(t, good, func(entries []archivetest.Entry) []archivetest.Entry {
				found := false
				for i := range entries {
					if entries[i].Name == "stores/stepfunctions.json" {
						entries[i].Data, found = []byte("[1,2,3]"), true
					}
				}
				require.True(t, found)
				return entries
			})
			require.Equal(t, http.StatusInternalServerError, s.importTarball(broken, "?reset_first=true"))
			for _, c := range checks {
				t.Run(c.name, func(t *testing.T) { c.verify(t, s) })
			}
		})
	}
}

// Dry-run applies the rows to empty copies, so a constraint violation is found
// without touching the live tables.
func TestDryRunFindsConstraintViolations(t *testing.T) {
	s := startServer(t, "aws", modePostgres)
	check := seedAWSSQS(t, s, "dry")
	body, _ := s.export()
	duplicated := rewriteEntries(t, body, func(entries []archivetest.Entry) []archivetest.Entry {
		var out []archivetest.Entry
		done := false
		for _, e := range entries {
			out = append(out, e)
			if !done && strings.HasPrefix(e.Name, "tables/resources/jc_resources/") && strings.HasSuffix(e.Name, ".ndjson") {
				out = append(out, archivetest.Entry{Name: "tables/resources/jc_resources/999999.ndjson", Data: e.Data})
				done = true
			}
		}
		require.True(t, done)
		return out
	})
	require.Equal(t, http.StatusBadRequest, s.importTarball(duplicated, "?dry_run=true"))
	require.Equal(t, http.StatusOK, s.importTarball(body, "?dry_run=true"))
	check.verify(t, s)
}

// Creating and deleting tables creates and drops their index tables, which must
// not make a running export fail.
func TestExportWhileDynamoDBTablesChange(t *testing.T) {
	s := startServer(t, "aws", modePostgres)
	client := awsdynamo.NewFromConfig(awsCfg(t, s), func(o *awsdynamo.Options) { o.BaseEndpoint = aws.String(s.base) })
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	stop := func() { cancel(); wg.Wait() }
	defer stop()
	for worker := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				name := aws.String(fmt.Sprintf("churn-%d-%d", worker, i))
				_, err := client.CreateTable(ctx, &awsdynamo.CreateTableInput{
					TableName: name,
					AttributeDefinitions: []dynamotypes.AttributeDefinition{
						{AttributeName: aws.String("pk"), AttributeType: dynamotypes.ScalarAttributeTypeS},
						{AttributeName: aws.String("g"), AttributeType: dynamotypes.ScalarAttributeTypeS},
					},
					KeySchema: []dynamotypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamotypes.KeyTypeHash}},
					GlobalSecondaryIndexes: []dynamotypes.GlobalSecondaryIndex{{
						IndexName:  aws.String("g"),
						KeySchema:  []dynamotypes.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: dynamotypes.KeyTypeHash}},
						Projection: &dynamotypes.Projection{ProjectionType: dynamotypes.ProjectionTypeAll},
					}},
					BillingMode: dynamotypes.BillingModePayPerRequest,
				})
				if err == nil {
					_, _ = client.DeleteTable(ctx, &awsdynamo.DeleteTableInput{TableName: name})
				}
			}
		}()
	}
	var last []byte
	for range 25 {
		last, _ = s.export() // fails the test unless the archive is complete
	}
	stop()
	require.Equal(t, http.StatusOK, s.importTarball(last, "?reset_first=true"))
}

func peakRSS(t *testing.T, s *server) int {
	t.Helper()
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", s.cmd.Process.Pid))
	if err != nil {
		t.Skip("needs /proc")
	}
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			kb, err := strconv.Atoi(strings.Fields(rest)[0])
			require.NoError(t, err)
			return kb << 10
		}
	}
	t.Skip("no VmHWM")
	return 0
}

// Server memory must not grow with the size of the snapshot. Measured as growth
// over idle, which does not depend on how the binary was built.
func TestSnapshotMemoryIsBounded(t *testing.T) {
	const objects, size, allowed = 8, 24 << 20, 48 << 20 // 192 MiB of objects
	s := startServer(t, "aws", modePostgres)
	client := awss3.NewFromConfig(awsCfg(t, s), func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(s.base)
		o.UsePathStyle = true
	})
	_, err := client.CreateBucket(context.Background(), &awss3.CreateBucketInput{Bucket: aws.String("memory-bound")})
	require.NoError(t, err)
	object := make([]byte, size)
	_, err = rand.Read(object)
	require.NoError(t, err)
	for i := range objects {
		_, err := client.PutObject(context.Background(), &awss3.PutObjectInput{
			Bucket: aws.String("memory-bound"), Key: aws.String(fmt.Sprintf("o%d", i)), Body: bytes.NewReader(object),
		})
		require.NoError(t, err)
	}

	s.Restart(t) // forget what uploading cost
	idle := peakRSS(t, s)
	body, _ := s.export()
	require.Greater(t, len(body), objects*size)
	grown := peakRSS(t, s) - idle
	require.Lessf(t, grown, allowed, "export grew the server by %d bytes", grown)

	require.Equal(t, http.StatusOK, s.importTarball(body, "?reset_first=true"))
	grown = peakRSS(t, s) - idle
	require.Lessf(t, grown, allowed, "import grew the server by %d bytes", grown)
}
