// Package adminclient is the CLI side of the emulator's export and import
// endpoints. Archives are streamed; neither direction buffers a whole file.
package adminclient

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"jaiscloud/internal/persistence/archive"
)

// maxReply bounds how much of an error or status reply is read.
const maxReply = 64 << 10

// ImportOptions are the query parameters of an import.
type ImportOptions struct {
	NewInstance  bool
	DryRun       bool
	MetadataOnly bool
}

func replyText(r io.Reader) string {
	body, _ := io.ReadAll(io.LimitReader(r, maxReply))
	return strings.TrimSpace(string(body))
}

// ExportOptions are the query parameters of an export.
type ExportOptions struct {
	MetadataOnly  bool
	ResourcesOnly bool
}

// Export saves a snapshot to output, or to stdout when output is "" or "-".
// A file is published only once the whole archive has arrived.
func Export(host, output string, opts ExportOptions) error {
	q := url.Values{}
	if opts.MetadataOnly {
		q.Set("metadata_only", "true")
	}
	if opts.ResourcesOnly {
		q.Set("resources_only", "true")
	}
	exportURL := host + "/_jaiscloud/export"
	if len(q) > 0 {
		exportURL += "?" + q.Encode()
	}
	resp, err := http.Get(exportURL)
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("export failed (HTTP %d): %s", resp.StatusCode, replyText(resp.Body))
	}

	if output == "" || output == "-" {
		if _, err := io.Copy(os.Stdout, resp.Body); err != nil {
			return fmt.Errorf("export incomplete: %w", err)
		}
		return nil
	}
	n, err := writeFile(output, resp.Body)
	if err != nil {
		return fmt.Errorf("export to %s: %w", output, err)
	}
	fmt.Fprintf(os.Stderr, "Export complete -> %s (%.2f MB)\n", output, float64(n)/(1024*1024))
	return nil
}

func writeFile(output string, src io.Reader) (int64, error) {
	// Pipes and devices cannot be replaced by rename.
	if info, err := os.Stat(output); err == nil && !info.Mode().IsRegular() {
		f, err := os.OpenFile(output, os.O_WRONLY, 0)
		if err != nil {
			return 0, err
		}
		n, err := io.Copy(f, src)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		return n, err
	}

	f, err := os.CreateTemp(filepath.Dir(output), "."+filepath.Base(output)+".*.tmp")
	if err != nil {
		return 0, err
	}
	defer os.Remove(f.Name()) // no-op after the rename
	defer f.Close()
	n, err := io.Copy(f, src)
	if err != nil {
		return 0, fmt.Errorf("incomplete: %w", err)
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	if err := f.Close(); err != nil {
		return 0, err
	}
	return n, os.Rename(f.Name(), output)
}

// Import uploads a snapshot from input, or from stdin when input is "" or "-".
func Import(host, input string, opts ImportOptions) error {
	q := url.Values{}
	if opts.NewInstance {
		q.Set("new_instance", "true")
	}
	if opts.DryRun {
		q.Set("dry_run", "true")
	}
	if opts.MetadataOnly {
		q.Set("metadata_only", "true")
	}
	importURL := host + "/_jaiscloud/import"
	if len(q) > 0 {
		importURL += "?" + q.Encode()
	}

	var body io.Reader = os.Stdin
	size := int64(-1)
	if input != "" && input != "-" {
		f, err := os.Open(input)
		if err != nil {
			return fmt.Errorf("read input: %w", err)
		}
		defer f.Close()
		if info, err := f.Stat(); err == nil && info.Mode().IsRegular() {
			size = info.Size()
		}
		body = f
	}

	req, err := http.NewRequest(http.MethodPost, importURL, io.NopCloser(body))
	if err != nil {
		return fmt.Errorf("import: %w", err)
	}
	req.Header.Set("Content-Type", archive.ContentType)
	if size >= 0 {
		req.ContentLength = size
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("import: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("import failed (HTTP %d): %s", resp.StatusCode, replyText(resp.Body))
	}

	var result map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxReply)).Decode(&result); err != nil {
		fmt.Fprintln(os.Stderr, "Import complete.")
		return nil
	}
	if dry, _ := result["dry_run"].(bool); dry {
		count, _ := result["stores_parseable"].(float64)
		if valid, _ := result["valid"].(bool); !valid {
			return fmt.Errorf("dry-run: snapshot is not valid")
		}
		fmt.Fprintf(os.Stderr, "Dry-run complete: %d stores parseable, no state modified.\n", int(count))
		return nil
	}
	count, _ := result["stores_restored"].(float64)
	fmt.Fprintf(os.Stderr, "Import complete (%d stores restored).\n", int(count))
	return nil
}
