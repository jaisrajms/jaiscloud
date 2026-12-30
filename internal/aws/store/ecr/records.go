package ecr

import (
	"context"
	"log/slog"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

const manifestKind = "ecr-manifest"

// SetRecords keeps manifests in rows instead of memory. Call it before serving.
func (s *MemoryECRStore) SetRecords(rows *records.Store) { s.rows = rows }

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
	if found {
		img.Manifest = string(row.Data)
	}
	return err
}

func internalError(err error) error {
	slog.Error("ecr: manifests", "err", err)
	return &ECRError{Code: "ServerException", Message: "The request could not be completed", Status: 500}
}
