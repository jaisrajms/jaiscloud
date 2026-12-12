package queue

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// parseQueueIdentifier extracts (account, queue name) from a public QueueUrl
// parameter. URLs are matched by their last two path segments, so the scheme,
// host and port are irrelevant. AWS requires a queue URL; a bare queue name is
// accepted only when the provider is configured to allow it.
func (p *QueueProvider) parseQueueIdentifier(raw string, nr *model.NormalizedRequest) (account, name string, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", model.NewProviderError("InvalidParameter", "QueueUrl is required", 400)
	}

	if strings.HasPrefix(raw, "arn:") {
		if nr.Origin != model.OriginInternal {
			return "", "", invalidQueueAddress(raw)
		}
		parts := strings.Split(raw, ":")
		if len(parts) < 6 || parts[4] == "" || parts[5] == "" {
			return "", "", invalidQueueAddress(raw)
		}
		name = parts[5]
		if i := strings.LastIndex(name, "/"); i >= 0 {
			name = name[i+1:]
		}
		return parts[4], name, nil
	}

	if strings.Contains(raw, "://") {
		u, parseErr := url.Parse(raw)
		if parseErr != nil {
			return "", "", invalidQueueAddress(raw)
		}
		parts := strings.Split(strings.Trim(u.Path, "/"), "/")
		switch {
		case len(parts) >= 2:
			account = parts[len(parts)-2]
			name = parts[len(parts)-1]
			if account == "" || name == "" {
				return "", "", invalidQueueAddress(raw)
			}
			return account, name, nil
		case len(parts) == 1 && p.allowBareQueueName:
			return nr.AccountID, parts[0], nil
		default:
			return "", "", invalidQueueAddress(raw)
		}
	}

	if !p.allowBareQueueName {
		return "", "", invalidQueueAddress(raw)
	}
	base := strings.TrimSuffix(raw, ".fifo")
	if !validQueueNameRe.MatchString(base) {
		return "", "", invalidQueueAddress(raw)
	}
	return nr.AccountID, raw, nil
}

func invalidQueueAddress(raw string) error {
	return model.NewProviderError("InvalidAddress",
		fmt.Sprintf("The address %s is not valid for this endpoint.", raw), 400)
}

// findQueueByName looks a queue up by name in an account/region scope. It tries
// the canonical URL for the current port first, then falls back to a scan so
// queues created under an older host/port remain addressable.
func (p *QueueProvider) findQueueByName(ctx context.Context, account, region string, port int, name string) (store.ResourceEntry, error) {
	if entry, err := p.resources.Get(ctx, account, region, "sqs_queues", QueueURL(port, account, name)); err == nil {
		entry.Account = account
		entry.Region = region
		return entry, nil
	}
	entries, err := p.resources.List(ctx, account, region, "sqs_queues", "")
	if err != nil {
		return store.ResourceEntry{}, err
	}
	for _, entry := range entries {
		if queueNameFromID(entry.ID) == name {
			entry.Account = account
			entry.Region = region
			return entry, nil
		}
	}
	return store.ResourceEntry{}, store.ErrNotFound
}

// resolveQueue resolves a public QueueUrl parameter to the stored queue entry.
func (p *QueueProvider) resolveQueue(ctx context.Context, nr *model.NormalizedRequest, raw string) (store.ResourceEntry, error) {
	account, name, err := p.parseQueueIdentifier(raw, nr)
	if err != nil {
		return store.ResourceEntry{}, err
	}
	entry, err := p.findQueueByName(ctx, account, nr.Region, nr.Port, name)
	if err != nil {
		return store.ResourceEntry{}, provider.StoreNotFoundError(err, "NotFound", "queue does not exist")
	}
	return entry, nil
}

// publicQueueURL builds the queue URL returned to the caller. It uses the
// request's host and scheme so clients addressing the emulator through another
// hostname do not receive a localhost URL.
func publicQueueURL(nr *model.NormalizedRequest, account, name string) string {
	scheme := "http"
	host := ""
	if nr.Raw != nil {
		if nr.Raw.TLS != nil {
			scheme = "https"
		}
		host = nr.Raw.Host
	}
	if host == "" {
		host = fmt.Sprintf("localhost:%d", nr.Port)
	}
	return fmt.Sprintf("%s://%s/%s/%s", scheme, host, account, name)
}

// publicQueueURLFromStored rewrites a stored canonical URL to the request's host.
func publicQueueURLFromStored(nr *model.NormalizedRequest, stored string) string {
	parts := strings.Split(strings.Trim(stored, "/"), "/")
	if len(parts) >= 2 {
		return publicQueueURL(nr, parts[len(parts)-2], parts[len(parts)-1])
	}
	return stored
}

func queueNameFromID(id string) string {
	if i := strings.LastIndex(id, "/"); i >= 0 {
		return id[i+1:]
	}
	return id
}
