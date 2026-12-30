package ecr

import (
	"context"
	"fmt"
	"log/slog"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

const manifestKind = "ecr-manifest"

// SetRecords keeps manifests in rows instead of memory. Call it before serving.
func (s *MemoryECRStore) SetRecords(rows *records.Store) { s.rows = rows }

func manifestOwner(registryID, repoName string) string {
	return records.Owner(registryID, "", repoName)
}

// storeManifest moves the manifest of img into a row.
func (s *MemoryECRStore) storeManifest(ctx context.Context, repo string, img *Image) error {
	if s.rows == nil || img.Manifest == "" {
		return nil
	}
	if err := s.rows.Keep(ctx, manifestKind, repo, img.Digest, 0, clock.Now(), []byte(img.Manifest)); err != nil {
		return err
	}
	img.Manifest = ""
	return nil
}

// loadManifest fills in the manifest of a copy of an image.
func (s *MemoryECRStore) loadManifest(repo string, img *Image) error {
	if s.rows == nil || img.Manifest != "" {
		return nil
	}
	row, found, err := s.rows.First(context.Background(),
		records.Query{Kind: manifestKind, Owner: repo, Part: &img.Digest})
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("manifest of %s in %s is missing", img.Digest, repo)
	}
	img.Manifest = string(row.Data)
	return nil
}

func internalError(err error) error {
	slog.Error("ecr: manifests", "err", err)
	return &ECRError{Code: "ServerException", Message: "The request could not be completed", Status: 500}
}
