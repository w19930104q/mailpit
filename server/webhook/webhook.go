package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/internal/logger"
	"github.com/axllent/mailpit/internal/storage"
	"golang.org/x/time/rate"
)

var (
	// RateLimit is the minimum number of seconds between requests.
	RateLimit = 1

	// Delay is the number of seconds to wait before sending each webhook request.
	Delay = 0

	rl rate.Sometimes

	once sync.Once

	// client is shared so connections to the webhook endpoint are reused
	client *http.Client
)

// maxIdleConns is the number of idle connections kept open to the webhook endpoint
const maxIdleConns = 100

// dedup tracks in-flight and recently completed deliveries so that concurrent
// retries and manual resends for the same message converge to one result.
var (
	dedupMu   sync.Mutex
	dedupDone = map[string]bool{} // messageID → already succeeded
	dedupBusy = map[string]bool{} // messageID → delivery in progress

	retryCtx    context.Context
	retryCancel context.CancelFunc
	retryOnce   sync.Once
)

// StartRetryLoop begins the background goroutine that picks up pending
// deliveries and retries them on schedule. Safe to call multiple times.
func StartRetryLoop() {
	retryOnce.Do(func() {
		retryCtx, retryCancel = context.WithCancel(context.Background())
		go retryLoop(retryCtx)
	})
}

// StopRetryLoop cancels the background retry goroutine.
func StopRetryLoop() {
	if retryCancel != nil {
		retryCancel()
	}
}

// retryPumpInterval is how often the retry loop checks for due deliveries.
const retryPumpInterval = 10 * time.Second

// retryLoop periodically queries for pending/failed deliveries that are due
// and re-attempts them.
func retryLoop(ctx context.Context) {
	ticker := time.NewTicker(retryPumpInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		records, err := storage.GetPendingDeliveries()
		if err != nil {
			logger.Log().Errorf("[webhook] error fetching pending deliveries: %s", err.Error())
			continue
		}

		for _, dr := range records {
			if dr.MessageID == "" {
				continue
			}

			dedupMu.Lock()
			if dedupDone[dr.MessageID] {
				dedupMu.Unlock()
				continue
			}
			if dedupBusy[dr.MessageID] {
				dedupMu.Unlock()
				continue
			}
			dedupBusy[dr.MessageID] = true
			dedupMu.Unlock()

			go func(mid string) {
				defer func() {
					dedupMu.Lock()
					delete(dedupBusy, mid)
					dedupMu.Unlock()
				}()

				// Build MessageSummary from stored message for the retry payload.
				// If the message no longer exists, mark as permanently failed.
				msg, err := storage.GetMessage(mid)
				if err != nil {
					logger.Log().Warnf("[webhook] cannot rebuild payload for retry of %s: %s", mid, err.Error())
					_, _ = storage.UpdateDeliveryFailed(mid, 0, "message not found")
					return
				}

				summary := storage.MessageSummary{
					ID:          msg.ID,
					MessageID:   msg.MessageID,
					From:        msg.From,
					To:          msg.To,
					Cc:          msg.Cc,
					Bcc:         msg.Bcc,
					ReplyTo:     msg.ReplyTo,
					Subject:     msg.Subject,
					Created:     msg.Date,
					Tags:        msg.Tags,
					Size:        msg.Size,
					Attachments: len(msg.Attachments),
				}

				b, err := json.Marshal(summary)
				if err != nil {
					logger.Log().Errorf("[webhook] cannot marshal retry payload for %s: %s", mid, err.Error())
					return
				}

				doSend(b, mid)
			}(dr.MessageID)
		}
	}
}

// Send will post the MessageSummary to a webhook (if configured).
// It records the delivery attempt, deduplicates by message ID, and
// schedules retries on failure.
func Send(msg any) {
	if config.WebhookURL == "" {
		return
	}

	initWebhookClient()

	rl.Do(func() {
		go func() {
			if Delay > 0 {
				time.Sleep(time.Duration(Delay) * time.Second)
			}

			b, err := json.Marshal(msg)
			if err != nil {
				logger.Log().Errorf("[webhook] invalid data: %s", err.Error())
				return
			}

			messageID := extractMessageID(b)
			if messageID == "" {
				doSend(b, "")
				return
			}

			dedupMu.Lock()
			if dedupDone[messageID] || storage.DeliveryExistsSent(messageID) {
				dedupMu.Unlock()
				logger.Log().Debugf("[webhook] message %s already delivered, skipping", messageID)
				return
			}
			if dedupBusy[messageID] {
				dedupMu.Unlock()
				logger.Log().Debugf("[webhook] message %s delivery in progress, skipping", messageID)
				return
			}
			dedupBusy[messageID] = true
			dedupMu.Unlock()

			defer func() {
				dedupMu.Lock()
				delete(dedupBusy, messageID)
				dedupMu.Unlock()
			}()

			if err := storage.UpsertDeliveryPending(messageID); err != nil {
				logger.Log().Warnf("[webhook] error recording pending for %s: %s", messageID, err.Error())
			}

			doSend(b, messageID)
		}()
	})
}

// doSend performs the actual HTTP POST and records the result.
// If messageID is empty, delivery is not tracked.
func doSend(b []byte, messageID string) {
	req, err := http.NewRequest("POST", config.WebhookURL, bytes.NewBuffer(b))
	if err != nil {
		logger.Log().Errorf("[webhook] error creating request: %s", err.Error())
		if messageID != "" {
			_, _ = storage.UpdateDeliveryFailed(messageID, 0, err.Error())
		}
		return
	}

	req.Header.Set("User-Agent", "Mailpit/"+config.Version)
	req.Header.Set("Content-Type", "application/json")

	if config.Label != "" {
		req.Header.Set("Mailpit-Label", config.Label)
	}

	resp, err := client.Do(req)
	if err != nil {
		logger.Log().Errorf("[webhook] error sending data for %s: %s", messageID, err.Error())
		if messageID != "" {
			_, _ = storage.UpdateDeliveryFailed(messageID, 0, err.Error())
		}
		return
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		errStr := fmt.Sprintf("HTTP %d", resp.StatusCode)
		logger.Log().Warnf("[webhook] %s returned %d for message %s", config.WebhookURL, resp.StatusCode, messageID)
		if messageID != "" {
			_, _ = storage.UpdateDeliveryFailed(messageID, resp.StatusCode, errStr)
		}
		return
	}

	if messageID != "" {
		dedupMu.Lock()
		dedupDone[messageID] = true
		dedupMu.Unlock()
		if err := storage.UpdateDeliverySent(messageID, resp.StatusCode); err != nil {
			logger.Log().Warnf("[webhook] error recording delivery for %s: %s", messageID, err.Error())
		}
	}

	logger.Log().Debugf("[webhook] delivered message %s to %s (%d)", messageID, config.WebhookURL, resp.StatusCode)
}

// extractMessageID extracts the MessageID field from a JSON payload.
func extractMessageID(b []byte) string {
	var m struct {
		MessageID string `json:"MessageID"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return ""
	}
	return m.MessageID
}

func initWebhookClient() {
	once.Do(func() {
		if RateLimit > 0 {
			rl = rate.Sometimes{Interval: time.Duration(RateLimit) * time.Second}
		} else {
			rl = rate.Sometimes{Every: 1}
		}

		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConns = maxIdleConns
		transport.MaxIdleConnsPerHost = maxIdleConns
		client = &http.Client{Timeout: 5 * time.Second, Transport: transport}
	})
}
