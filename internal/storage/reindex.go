package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/mail"
	"os"

	"github.com/axllent/mailpit/internal/logger"
	"github.com/axllent/mailpit/internal/mimeparser"
	"github.com/jhillyerd/enmime/v2"
	"github.com/leporo/sqlf"
)

// ReindexAll will regenerate the search text and snippet for a message
// and update the database.
func ReindexAll() {
	processed := make(map[string]bool)
	chunkSize := 1000
	finished := 0
	total := 0

	parser := mimeparser.New()

	for {
		ids := collectUnprocessedIDs(processed)
		if len(ids) == 0 {
			break
		}

		total += len(ids)

		if finished == 0 {
			logger.Log().Infof("reindexing %d messages", total)
		} else {
			logger.Log().Infof("reindexing %d new messages that arrived during reindex (%d total)", len(ids), total)
		}

		chunks := chunkBy(ids, chunkSize)

		for _, chunk := range chunks {
			finished += processChunk(parser, chunk, finished, total)
		}
	}
}

func chunkBy[T any](items []T, chunkSize int) (chunks [][]T) {
	for chunkSize < len(items) {
		items, chunks = items[chunkSize:], append(chunks, items[0:chunkSize:chunkSize])
	}

	return append(chunks, items)
}

// collectUnprocessedIDs returns message IDs that have not yet been processed during this reindex run.
func collectUnprocessedIDs(processed map[string]bool) []string {
	ids := []string{}
	var i string

	err := sqlf.Select("ID").To(&i).
		From(tenant("mailbox")).
		OrderBy("Created DESC").
		QueryAndClose(context.TODO(), db, func(_ *sql.Rows) {
			if !processed[i] {
				ids = append(ids, i)
			}
		})

	if err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
		os.Exit(1)
	}

	for _, id := range ids {
		processed[id] = true
	}

	return ids
}

type updateStruct struct {
	ID             string
	SearchText     string
	Snippet        string
	Metadata       string
	MetaSearchText string
}

// processChunk reindexes a single chunk of message IDs and returns the number successfully processed.
func processChunk(parser *enmime.Parser, ids []string, finished, total int) int {
	updates := []updateStruct{}

	for _, id := range ids {
		raw, err := GetMessageRaw(id)
		if err != nil {
			logger.Log().Error(err)
			continue
		}

		r := bytes.NewReader(raw)

		env, err := parser.ReadEnvelope(r)
		if err != nil {
			logger.Log().Errorf("[message] %s", err.Error())
			continue
		}

		meta, _ := GetMetadata(id)

		fromJSON := addressToSlice(env, "From")
		if len(fromJSON) > 0 {
			meta.From = fromJSON[0]
		} else if env.GetHeader("From") != "" {
			meta.From = &mail.Address{Name: env.GetHeader("From")}
		} else {
			meta.From = nil
		}
		meta.To = addressToSlice(env, "To")
		meta.Cc = addressToSlice(env, "Cc")
		meta.Bcc = addressToSlice(env, "Bcc")
		meta.ReplyTo = addressToSlice(env, "Reply-To")

		MetadataJSON, err := json.Marshal(meta)
		if err != nil {
			logger.Log().Errorf("[message] %s", err.Error())
			continue
		}

		metaSearchText, err := createMetaSearchText(meta, env.GetHeader("Subject"))
		if err != nil {
			logger.Log().Errorf("[message] %s", err.Error())
			continue
		}

		searchText, snippet := searchTextAndSnippet(env)

		u := updateStruct{}
		u.ID = id
		u.SearchText = searchText
		u.Snippet = snippet
		u.Metadata = string(MetadataJSON)
		u.MetaSearchText = metaSearchText

		updates = append(updates, u)
	}

	if len(updates) == 0 {
		return 0
	}

	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
		return 0
	}

	defer func() { _ = tx.Rollback() }()

	for _, u := range updates {
		_, err = tx.Exec(fmt.Sprintf(`UPDATE %s SET SearchText = ?, Snippet = ?, Metadata = ?, MetaSearchText = ? WHERE ID = ?`, tenant("mailbox")), u.SearchText, u.Snippet, u.Metadata, u.MetaSearchText, u.ID)
		if err != nil {
			logger.Log().Errorf("[db] %s", err.Error())
			continue
		}
	}

	if err := tx.Commit(); err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
		return 0
	}

	n := len(updates)
	logger.Log().Printf("reindexed: %d / %d (%d%%)", finished+n, total, (finished+n)*100/total)

	return n
}
