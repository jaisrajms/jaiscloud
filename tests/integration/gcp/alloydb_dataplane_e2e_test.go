//go:build alloydb_dataplane_e2e

package gcp_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func alloydbE2EHostPort() (string, string) {
	host := os.Getenv("ALLOYDB_E2E_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	port := os.Getenv("ALLOYDB_E2E_PORT")
	if port == "" {
		port = "5432"
	}
	return host, port
}

func tarHasPrefix(t *testing.T, body []byte, prefix string) bool {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("gzip: %v", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return false
		}
		if err != nil {
			t.Fatalf("tar: %v", err)
		}
		if strings.HasPrefix(h.Name, prefix) {
			return true
		}
	}
}

func TestAlloyDBDataPlaneE2E(t *testing.T) {
	base := gcpBase()
	project := os.Getenv("ALLOYDB_E2E_PROJECT")
	if project == "" {
		project = "jaiscloud-project"
	}
	loc := "us-central1"
	cluster := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	host, port := alloydbE2EHostPort()
	ctx := context.Background()

	resetState(t)
	defer resetState(t)

	// Create cluster via the public REST API (bare origin, AlloyDB body signal).
	clusterBody := fmt.Sprintf(`{"clusterType":"PRIMARY","databaseVersion":"POSTGRES_18","initialUser":{"user":"e2euser","password":"e2epass"}}`)
	resp, body := do(t, http.MethodPost, fmt.Sprintf("/v1/projects/%s/locations/%s/clusters?clusterId=%s", project, loc, cluster), []byte(clusterBody), map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create cluster HTTP %d: %s", resp.StatusCode, body)
	}
	instBody := `{"instanceType":"PRIMARY"}`
	resp, body = do(t, http.MethodPost, fmt.Sprintf("/v1/projects/%s/locations/%s/clusters/%s/instances?instanceId=primary", project, loc, cluster), []byte(instBody), map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create instance HTTP %d: %s", resp.StatusCode, body)
	}
	resp, body = do(t, http.MethodGet, fmt.Sprintf("/v1/projects/%s/locations/%s/clusters/%s/instances/primary", project, loc, cluster), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get instance HTTP %d: %s", resp.StatusCode, body)
	}
	var inst map[string]any
	if err := json.Unmarshal(body, &inst); err != nil {
		t.Fatal(err)
	}
	if inst["ipAddress"] != host {
		t.Fatalf("instance ipAddress = %v, want %s", inst["ipAddress"], host)
	}

	// Doctor reports shared mode.
	resp, body = do(t, http.MethodGet, "/_jaiscloud/doctor", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("doctor HTTP %d: %s", resp.StatusCode, body)
	}
	var doc map[string]any
	_ = json.Unmarshal(body, &doc)
	adb, _ := doc["alloydb"].(map[string]any)
	if adb["mode"] != "shared" {
		t.Fatalf("doctor alloydb = %v", doc["alloydb"])
	}

	// Connect as the created initial user and seed data.
	userDSN := fmt.Sprintf("postgres://e2euser:e2epass@%s:%s/postgres?sslmode=disable", host, port)
	uconn, err := pgx.Connect(ctx, userDSN)
	if err != nil {
		t.Fatalf("connect initial user: %v", err)
	}
	var currentUser string
	if err := uconn.QueryRow(ctx, "SELECT current_user").Scan(&currentUser); err != nil || currentUser != "e2euser" {
		t.Fatalf("current_user = %q err=%v", currentUser, err)
	}
	if _, err := uconn.Exec(ctx, "CREATE DATABASE appdb"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	_ = uconn.Close(ctx)
	adminConn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres:postgres@%s:%s/postgres?sslmode=disable", host, port))
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	_ = adminConn.Close(ctx)
	appDSN := fmt.Sprintf("postgres://e2euser:e2epass@%s:%s/appdb?sslmode=disable", host, port)
	appConn, err := pgx.Connect(ctx, appDSN)
	if err != nil {
		t.Fatalf("connect appdb: %v", err)
	}
	if _, err := appConn.Exec(ctx, "CREATE TABLE items(id int primary key, name text); INSERT INTO items VALUES (1,'one')"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	_ = appConn.Close(ctx)

	// metadata_only export omits data-plane entries.
	resp, metaExport := do(t, http.MethodGet, "/_jaiscloud/export?metadata_only=true", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metadata export HTTP %d: %s", resp.StatusCode, metaExport)
	}
	if tarHasPrefix(t, metaExport, "dataplanes/") {
		t.Fatal("metadata_only export included data-plane entries")
	}

	// Full export includes dataplanes and imports back after reset.
	resp, exportBytes := do(t, http.MethodGet, "/_jaiscloud/export", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("export HTTP %d", resp.StatusCode)
	}
	if !tarHasPrefix(t, exportBytes, "dataplanes/alloydb/manifest.json") {
		t.Fatal("full export missing dataplanes/alloydb/manifest.json")
	}

	// Named snapshot captures DB state, then mutate and revert.
	req, _ := http.NewRequest(http.MethodPost, base+"/_jaiscloud/snapshot", bytes.NewReader([]byte(`{"name":"e2e-base"}`)))
	req.Header.Set("Content-Type", "application/json")
	nresp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	nb, _ := io.ReadAll(nresp.Body)
	nresp.Body.Close()
	if nresp.StatusCode != http.StatusCreated {
		t.Fatalf("snapshot create HTTP %d: %s", nresp.StatusCode, nb)
	}
	appConn, err = pgx.Connect(ctx, appDSN)
	if err != nil {
		t.Fatalf("connect appdb after snapshot: %v", err)
	}
	if _, err := appConn.Exec(ctx, "INSERT INTO items VALUES (2,'two')"); err != nil {
		t.Fatalf("mutate: %v", err)
	}
	_ = appConn.Close(ctx)
	resp, body = do(t, http.MethodPost, "/_jaiscloud/snapshot/e2e-base/revert?reset_first=true", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("snapshot revert HTTP %d: %s", resp.StatusCode, body)
	}
	appConn, err = pgx.Connect(ctx, appDSN)
	if err != nil {
		t.Fatalf("connect appdb after revert: %v", err)
	}
	var count int
	if err := appConn.QueryRow(ctx, "SELECT count(*) FROM items").Scan(&count); err != nil || count != 1 {
		t.Fatalf("after revert count=%d err=%v, want 1", count, err)
	}
	_ = appConn.Close(ctx)

	// Reset then import the full export and verify DB data survives.
	resetState(t)
	resp, body = do(t, http.MethodPost, "/_jaiscloud/import?reset_first=true", exportBytes, map[string]string{"Content-Type": "application/x-tar"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("import HTTP %d: %s", resp.StatusCode, body)
	}
	resp, body = do(t, http.MethodGet, fmt.Sprintf("/v1/projects/%s/locations/%s/clusters/%s/instances/primary", project, loc, cluster), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get instance after import HTTP %d: %s", resp.StatusCode, body)
	}
	appConn, err = pgx.Connect(ctx, appDSN)
	if err != nil {
		t.Fatalf("connect appdb after import: %v", err)
	}
	if err := appConn.QueryRow(ctx, "SELECT name FROM items WHERE id=1").Scan(&currentUser); err != nil || currentUser != "one" {
		t.Fatalf("imported data: %v %q", err, currentUser)
	}
	_ = appConn.Close(ctx)
	_, _ = do(t, http.MethodDelete, "/_jaiscloud/snapshot/e2e-base?yes=true", nil, nil)
}
