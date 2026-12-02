CREATE TABLE IF NOT EXISTS {{ tenant "webhook_delivery" }} (
	MessageID TEXT PRIMARY KEY NOT NULL,
	Status TEXT NOT NULL DEFAULT 'pending',
	Attempts INTEGER NOT NULL DEFAULT 0,
	LastAttempt INTEGER NOT NULL DEFAULT 0,
	NextAttempt INTEGER NOT NULL DEFAULT 0,
	LastStatus INT NOT NULL DEFAULT 0,
	LastError TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS {{ tenant "idx_webhook_delivery_status" }} ON {{ tenant "webhook_delivery" }} (Status);
CREATE INDEX IF NOT EXISTS {{ tenant "idx_webhook_delivery_next" }} ON {{ tenant "webhook_delivery" }} (NextAttempt);
