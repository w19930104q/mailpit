package storage

import (
	"fmt"
	"time"

	"github.com/axllent/mailpit/internal/logger"
	"github.com/axllent/mailpit/server/websockets"
)

// DeliveryStatus is the delivery status of a webhook notification for a message.
type DeliveryStatus string

const (
	DeliveryPending   DeliveryStatus = "pending"
	DeliverySent      DeliveryStatus = "sent"
	DeliveryFailed    DeliveryStatus = "failed"
	DeliveryPermanent DeliveryStatus = "permanent"
)

// DeliveryRecord tracks the webhook delivery state for a single message.
type DeliveryRecord struct {
	MessageID   string
	Status      DeliveryStatus
	Attempts    int
	LastAttempt int64
	NextAttempt int64
	LastStatus  int
	LastError   string
}

// DeliveryEvent is broadcast to websocket clients when delivery status changes.
type DeliveryEvent struct {
	MessageID  string `json:"MessageID"`
	Status     string `json:"Status"`
	Attempts   int    `json:"Attempts"`
	LastStatus int    `json:"LastStatus"`
	LastError  string `json:"LastError"`
}

// UpsertDeliveryPending records an initial pending delivery for a message, or does nothing if
// a record already exists (so retries and manual resends converge on a single record).
func UpsertDeliveryPending(messageID string) error {
	now := time.Now().UnixMilli()

	_, err := db.Exec(
		fmt.Sprintf(`INSERT OR IGNORE INTO %s (MessageID, Status, Attempts, LastAttempt, NextAttempt, LastStatus, LastError) VALUES (?, ?, 0, 0, ?, 0, '')`, tenant("webhook_delivery")),
		messageID, string(DeliveryPending), now,
	)
	return err
}

// UpdateDeliverySent marks a delivery as successful and broadcasts the update.
func UpdateDeliverySent(messageID string, statusCode int) error {
	now := time.Now().UnixMilli()

	res, err := db.Exec(
		fmt.Sprintf(`UPDATE %s SET Status = ?, Attempts = Attempts + 1, LastAttempt = ?, LastStatus = ?, LastError = '', NextAttempt = 0 WHERE MessageID = ?`, tenant("webhook_delivery")),
		string(DeliverySent), now, statusCode, messageID,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("no delivery record for message %s", messageID)
	}

	broadcastDeliveryEvent(messageID, DeliverySent, 0, statusCode, "")
	return nil
}

// UpdateDeliveryFailed records a failed attempt and schedules a retry with exponential backoff.
// Returns the next attempt time in Unix milliseconds.
func UpdateDeliveryFailed(messageID string, statusCode int, errStr string) (int64, error) {
	now := time.Now().UnixMilli()

	backoff := []int64{30_000, 60_000, 120_000, 240_000, 480_000, 960_000, 1_920_000}
	maxRetries := len(backoff)

	var attempts int
	row := db.QueryRow(
		fmt.Sprintf(`SELECT Attempts FROM %s WHERE MessageID = ?`, tenant("webhook_delivery")),
		messageID,
	)
	if err := row.Scan(&attempts); err != nil {
		next := now + backoff[0]
		_, err := db.Exec(
			fmt.Sprintf(`INSERT OR REPLACE INTO %s (MessageID, Status, Attempts, LastAttempt, NextAttempt, LastStatus, LastError) VALUES (?, ?, 1, ?, ?, ?, ?)`, tenant("webhook_delivery")),
			messageID, string(DeliveryFailed), now, next, statusCode, errStr,
		)
		if err == nil {
			broadcastDeliveryEvent(messageID, DeliveryFailed, 1, statusCode, errStr)
		}
		return next, err
	}

	attempts++
	var next int64
	status := DeliveryFailed

	if attempts > maxRetries {
		status = DeliveryPermanent
		next = 0
	} else {
		next = now + backoff[attempts-1]
	}

	_, err := db.Exec(
		fmt.Sprintf(`UPDATE %s SET Status = ?, Attempts = ?, LastAttempt = ?, NextAttempt = ?, LastStatus = ?, LastError = ? WHERE MessageID = ?`, tenant("webhook_delivery")),
		string(status), attempts, now, next, statusCode, errStr, messageID,
	)
	if err == nil {
		broadcastDeliveryEvent(messageID, status, attempts, statusCode, errStr)
	}

	return next, err
}

// DeliveryExistsSent returns true if a message already has a successful delivery record.
func DeliveryExistsSent(messageID string) bool {
	var status string
	err := db.QueryRow(
		fmt.Sprintf(`SELECT Status FROM %s WHERE MessageID = ?`, tenant("webhook_delivery")),
		messageID,
	).Scan(&status)
	if err != nil {
		return false
	}
	return DeliveryStatus(status) == DeliverySent
}

// GetPendingDeliveries returns all delivery records that are pending retry and due.
func GetPendingDeliveries() ([]DeliveryRecord, error) {
	now := time.Now().UnixMilli()

	rows, err := db.Query(
		fmt.Sprintf(`SELECT MessageID, Status, Attempts, LastAttempt, NextAttempt, LastStatus, LastError FROM %s WHERE Status IN (?, ?) AND NextAttempt <= ? AND NextAttempt > 0`, tenant("webhook_delivery")),
		string(DeliveryPending), string(DeliveryFailed), now,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []DeliveryRecord
	for rows.Next() {
		var dr DeliveryRecord
		var status string
		if err := rows.Scan(&dr.MessageID, &status, &dr.Attempts, &dr.LastAttempt, &dr.NextAttempt, &dr.LastStatus, &dr.LastError); err != nil {
			logger.Log().Errorf("[delivery] error scanning pending delivery: %s", err.Error())
			continue
		}
		dr.Status = DeliveryStatus(status)
		results = append(results, dr)
	}
	return results, rows.Err()
}

// broadcastDeliveryEvent sends a delivery status update through the websocket notification chain.
func broadcastDeliveryEvent(messageID string, status DeliveryStatus, attempts int, lastStatus int, lastError string) {
	websockets.Broadcast("delivery", DeliveryEvent{
		MessageID:  messageID,
		Status:     string(status),
		Attempts:   attempts,
		LastStatus: lastStatus,
		LastError:  lastError,
	})
}

