package storage

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/jhillyerd/enmime/v2"
)

// TestTagCountAfterDelete verifies that after batch-tagging emails and deleting
// the largest one, GetAllTagsCount correctly reflects the deletion by decreasing
// the tag's message count. It uses the production code paths: Store, SetMessageTags,
// DeleteMessages, GetAllTagsCount, CountTotal, List.
func TestTagCountAfterDelete(t *testing.T) {
	setup("")
	defer Close()

	// Step 1: Store 5 emails with different sizes so we can identify the largest
	ids := make([]string, 5)
	sizes := make([]uint64, 5)

	for i := range 5 {
		msg := enmime.Builder().
			From("Sender", "sender@example.com").
			To(fmt.Sprintf("Rec%d", i), fmt.Sprintf("rec%d@example.com", i)).
			Subject(fmt.Sprintf("test %d", i)).
			Text([]byte(bytes.Repeat([]byte("x"), (i+1)*100)))

		env, err := msg.Build()
		if err != nil {
			t.Fatal(err)
		}
		buf := new(bytes.Buffer)
		if err := env.Encode(buf); err != nil {
			t.Fatal(err)
		}
		bodyBytes := buf.Bytes()

		id, err := Store(&bodyBytes, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id

		// Record the size from the stored message
		summaries, err := List(0, 0, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(summaries) > 0 && summaries[0].ID == id {
			sizes[i] = summaries[0].Size
		} else {
			sizes[i] = uint64(len(bodyBytes))
		}
	}

	// Step 2: Batch-tag all 5 emails with the same tag
	const tagName = "integration-test-tag"
	for _, id := range ids {
		if _, err := SetMessageTags(id, []string{tagName}); err != nil {
			t.Fatal(err)
		}
	}

	// Verify initial tag count
	tagCounts := GetAllTagsCount()
	if tagCounts[tagName] != 5 {
		t.Fatalf("initial tag count: got %d, want 5", tagCounts[tagName])
	}

	// Step 3: Find the largest email by size and delete it
	var largestIdx int
	for i := 1; i < 5; i++ {
		if sizes[i] > sizes[largestIdx] {
			largestIdx = i
		}
	}
	largestID := ids[largestIdx]

	if err := DeleteMessages([]string{largestID}); err != nil {
		t.Fatal(err)
	}

	// Step 4: Verify tag count decreased from 5 to 4
	tagCounts = GetAllTagsCount()
	if tagCounts[tagName] != 4 {
		t.Errorf("tag count after delete: got %d, want 4", tagCounts[tagName])
	}

	// Step 5: Verify total message count matches
	if total := CountTotal(); total != 4 {
		t.Errorf("total messages: got %d, want 4", total)
	}

	// Step 6: Verify List returns exactly the remaining messages
	remaining, err := List(0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 4 {
		t.Errorf("List returned %d messages, want 4", len(remaining))
	}

	// Verify the deleted message is NOT in the list
	for _, m := range remaining {
		if m.ID == largestID {
			t.Errorf("deleted message %s still appears in List", largestID)
		}
	}

	// Verify all remaining messages have the tag
	for _, m := range remaining {
		hasTag := false
		for _, tag := range m.Tags {
			if tag == tagName {
				hasTag = true
				break
			}
		}
		if !hasTag {
			t.Errorf("remaining message %s is missing tag %s", m.ID, tagName)
		}
	}
}

// TestSearchAfterPrune verifies that after time-based cleanup (pruneMessages),
// Search does not return deleted messages. It uses the production code paths.
func TestSearchAfterPrune(t *testing.T) {
	setup("")
	defer Close()

	// Store messages with old timestamps by using the seed helper,
	// then prune them with --max-age
	config.MaxAgeInHours = 1
	defer func() { config.MaxAgeInHours = 0 }()

	// Step 1: Store 3 emails - we'll create them with actual Store
	// and manipulate the Created timestamp directly for the prune test
	ids := make([]string, 3)
	var searchTerm string

	for i := range 3 {
		text := fmt.Sprintf("unique-search-term-%d", i)
		if i == 0 {
			searchTerm = text
		}

		msg := enmime.Builder().
			From("Sender", "sender@example.com").
			To(fmt.Sprintf("Rec%d", i), fmt.Sprintf("rec%d@example.com", i)).
			Subject(fmt.Sprintf("prune test %d", i)).
			Text([]byte(text))

		env, err := msg.Build()
		if err != nil {
			t.Fatal(err)
		}
		buf := new(bytes.Buffer)
		if err := env.Encode(buf); err != nil {
			t.Fatal(err)
		}
		bodyBytes := buf.Bytes()

		id, err := Store(&bodyBytes, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}

	// Verify all 3 messages are searchable
	results, total, err := Search(searchTerm, "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 {
		t.Fatalf("search before prune: got %d results, want 1", total)
	}
	if len(results) != 1 || results[0].ID != ids[0] {
		t.Fatalf("search before prune returned wrong message")
	}

	// Step 2: Set the Created timestamp of all messages to 2 hours ago
	// to make them eligible for --max-age=1 pruning
	twoHoursAgo := time.Now().Add(-2 * time.Hour).UnixMilli()
	for _, id := range ids {
		_, err := db.Exec(`UPDATE `+tenant("mailbox")+` SET Created = ? WHERE ID = ?`, twoHoursAgo, id)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Step 3: Run prune (time-based cleanup via production code path)
	pruneMessages()

	// Step 4: Verify all messages were pruned
	if total := CountTotal(); total != 0 {
		t.Errorf("messages remaining after prune: %d, want 0", total)
	}

	// Step 5: Verify Search no longer finds the deleted content
	_, total, err = Search(searchTerm, "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 0 {
		t.Errorf("search after prune: got %d results, want 0 (deleted content should not be searchable)", total)
	}

	// Step 6: Verify List matches CountTotal
	remaining, err := List(0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Errorf("List after prune: got %d messages, want 0", len(remaining))
	}

	// Step 7: Verify GetAllTagsCount is empty
	tagCounts := GetAllTagsCount()
	if len(tagCounts) != 0 {
		t.Errorf("tags remaining after prune: got %d tags, want 0: %v", len(tagCounts), tagCounts)
	}
}

// TestTwoSameTagEmailsTagCountAndSearch is the core test: two emails with the
// same tag, one is deleted, then time-based cleanup runs. Verifies tag count
// and search results at each step using only production code paths.
func TestTwoSameTagEmailsTagCountAndSearch(t *testing.T) {
	setup("")
	defer Close()

	// Step 1: Store two emails with different sizes
	const tagName = "shared-tag"

	msg1 := enmime.Builder().
		From("Sender", "sender@example.com").
		To("Rec1", "rec1@example.com").
		Subject("shared tag email 1").
		Text([]byte("content-for-email-one unique-alpha"))

	env1, err := msg1.Build()
	if err != nil {
		t.Fatal(err)
	}
	buf1 := new(bytes.Buffer)
	if err := env1.Encode(buf1); err != nil {
		t.Fatal(err)
	}
	body1 := buf1.Bytes()

	id1, err := Store(&body1, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Email 2: larger body
	msg2 := enmime.Builder().
		From("Sender", "sender@example.com").
		To("Rec2", "rec2@example.com").
		Subject("shared tag email 2").
		Text([]byte("content-for-email-two unique-beta " + string(bytes.Repeat([]byte("padding "), 200))))

	env2, err := msg2.Build()
	if err != nil {
		t.Fatal(err)
	}
	buf2 := new(bytes.Buffer)
	if err := env2.Encode(buf2); err != nil {
		t.Fatal(err)
	}
	body2 := buf2.Bytes()

	id2, err := Store(&body2, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Step 2: Batch-tag both emails with the same tag
	for _, id := range []string{id1, id2} {
		if _, err := SetMessageTags(id, []string{tagName}); err != nil {
			t.Fatal(err)
		}
	}

	// Step 3: Verify initial state
	if total := CountTotal(); total != 2 {
		t.Fatalf("initial total: got %d, want 2", total)
	}
	tagCounts := GetAllTagsCount()
	if tagCounts[tagName] != 2 {
		t.Fatalf("initial tag count: got %d, want 2", tagCounts[tagName])
	}

	// Both messages should appear in List
	listed, err := List(0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 {
		t.Fatalf("initial List: got %d, want 2", len(listed))
	}

	// Search should find both by tag
	_, tagTotal, err := Search("tag:"+tagName, "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if tagTotal != 2 {
		t.Fatalf("tag search before delete: got %d, want 2", tagTotal)
	}

	// Step 4: Delete the larger email (id2) - single message deletion
	// id2 should be larger because of the padding
	if err := DeleteMessages([]string{id2}); err != nil {
		t.Fatal(err)
	}

	// Step 5: Verify tag count decreased from 2 to 1
	tagCounts = GetAllTagsCount()
	if tagCounts[tagName] != 1 {
		t.Errorf("tag count after single delete: got %d, want 1", tagCounts[tagName])
	}

	// Step 6: Verify list count matches CountTotal
	if total := CountTotal(); total != 1 {
		t.Errorf("total after delete: got %d, want 1", total)
	}
	listed, err = List(0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 {
		t.Errorf("List after delete: got %d messages, want 1", len(listed))
	}
	if len(listed) > 0 && listed[0].ID != id1 {
		t.Errorf("remaining message is %s, want %s", listed[0].ID, id1)
	}

	// Step 7: Search should NOT find the deleted email's content
	_, total, err := Search("unique-beta", "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 0 {
		t.Errorf("search for deleted email content: got %d results, want 0", total)
	}

	// But search should still find the remaining email's content
	_, total, err = Search("unique-alpha", "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 {
		t.Errorf("search for remaining email content: got %d results, want 1", total)
	}

	// Tag search should find only 1
	_, tagTotal, err = Search("tag:"+tagName, "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if tagTotal != 1 {
		t.Errorf("tag search after delete: got %d, want 1", tagTotal)
	}

	// Step 8: Time-based cleanup - set the remaining message to old timestamp
	config.MaxAgeInHours = 1
	defer func() { config.MaxAgeInHours = 0 }()

	twoHoursAgo := time.Now().Add(-2 * time.Hour).UnixMilli()
	_, err = db.Exec(`UPDATE `+tenant("mailbox")+` SET Created = ? WHERE ID = ?`, twoHoursAgo, id1)
	if err != nil {
		t.Fatal(err)
	}

	// Run prune via production code path
	pruneMessages()

	// Step 9: Verify everything is cleaned up
	if total := CountTotal(); total != 0 {
		t.Errorf("total after prune: got %d, want 0", total)
	}
	listed, err = List(0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 0 {
		t.Errorf("List after prune: got %d messages, want 0", len(listed))
	}

	// Search should find nothing
	_, total, err = Search("unique-alpha", "", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 0 {
		t.Errorf("search after prune: got %d results, want 0 (deleted content should not be searchable)", total)
	}

	// Tag count should be 0
	tagCounts = GetAllTagsCount()
	if tagCounts[tagName] != 0 {
		t.Errorf("tag count after prune: got %d, want 0", tagCounts[tagName])
	}

	// GetAllTags should be empty
	allTags := GetAllTags()
	if len(allTags) != 0 {
		t.Errorf("GetAllTags after prune: got %d tags, want 0: %v", len(allTags), allTags)
	}
}

// TestListCountMatchesVisible verifies that List() returns exactly the number
// of messages reported by CountTotal(), with and without search filtering.
func TestListCountMatchesVisible(t *testing.T) {
	setup("")
	defer Close()

	// Store 10 emails
	ids := make([]string, 10)
	for i := range 10 {
		msg := enmime.Builder().
			From("Sender", "sender@example.com").
			To(fmt.Sprintf("Rec%d", i), fmt.Sprintf("rec%d@example.com", i)).
			Subject(fmt.Sprintf("list test %d", i)).
			Text([]byte(fmt.Sprintf("list-test-content-%d", i)))

		env, err := msg.Build()
		if err != nil {
			t.Fatal(err)
		}
		buf := new(bytes.Buffer)
		if err := env.Encode(buf); err != nil {
			t.Fatal(err)
		}
		bodyBytes := buf.Bytes()

		id, err := Store(&bodyBytes, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}

	// Verify: List without filters matches CountTotal
	listed, err := List(0, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	total := CountTotal()
	if uint64(len(listed)) != total {
		t.Errorf("List returned %d messages but CountTotal says %d", len(listed), total)
	}
	if total != 10 {
		t.Errorf("expected 10 messages, got %d", total)
	}

	// Delete 3 messages
	if err := DeleteMessages(ids[:3]); err != nil {
		t.Fatal(err)
	}

	// Verify again after deletion
	listed, err = List(0, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	total = CountTotal()
	if uint64(len(listed)) != total {
		t.Errorf("after delete: List returned %d messages but CountTotal says %d", len(listed), total)
	}
	if total != 7 {
		t.Errorf("expected 7 messages after delete, got %d", total)
	}

	// Search should match List count
	_, searchTotal, err := Search("list-test-content", "", 0, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	if searchTotal != 7 {
		t.Errorf("search matches %d messages, want 7", searchTotal)
	}
}

// TestBatchTagSingleDeletePruneIntegration is the main integration test
// requested: one batch tagging, one single message deletion, one time-based
// cleanup, with two same-tag emails for reading tag count and search results.
// All counts must match actual visible emails using production code paths.
func TestBatchTagSingleDeletePruneIntegration(t *testing.T) {
	setup("")
	defer Close()

	const tagName = "batch-tag-test"

	// === Phase 1: Batch-tag emails ===
	// Store 4 emails with incrementing sizes
	ids := make([]string, 4)
	for i := range 4 {
		padding := bytes.Repeat([]byte("padding "), (i+1)*50)
		msg := enmime.Builder().
			From("Sender", "sender@example.com").
			To(fmt.Sprintf("R%d", i), fmt.Sprintf("r%d@example.com", i)).
			Subject(fmt.Sprintf("batch %d", i)).
			Text(append([]byte(fmt.Sprintf("batch-unique-%d ", i)), padding...))

		env, err := msg.Build()
		if err != nil {
			t.Fatal(err)
		}
		buf := new(bytes.Buffer)
		if err := env.Encode(buf); err != nil {
			t.Fatal(err)
		}
		b := buf.Bytes()

		id, err := Store(&b, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}

	// Batch-tag ALL 4 emails in one conceptual operation
	for _, id := range ids {
		if _, err := SetMessageTags(id, []string{tagName}); err != nil {
			t.Fatal(err)
		}
	}

	// Verify initial state
	if total := CountTotal(); total != 4 {
		t.Fatalf("initial total: %d, want 4", total)
	}
	tc := GetAllTagsCount()
	if tc[tagName] != 4 {
		t.Fatalf("initial tag count: %d, want 4", tc[tagName])
	}

	// Search by tag should find all 4
	_, tagTotal, _ := Search("tag:"+tagName, "", 0, 0, 10)
	if tagTotal != 4 {
		t.Fatalf("initial tag search: %d, want 4", tagTotal)
	}

	// List must match CountTotal
	listed, _ := List(0, 0, 10)
	if len(listed) != int(CountTotal()) {
		t.Fatalf("List/CountTotal mismatch: List=%d CountTotal=%d", len(listed), CountTotal())
	}

	// === Phase 2: Delete the largest email (ids[3] has the most padding) ===
	// The largest is the last one (most padding)
	largestID := ids[3]
	largestUnique := "batch-unique-3"

	if err := DeleteMessages([]string{largestID}); err != nil {
		t.Fatal(err)
	}

	// Verify tag count decreased: 4 -> 3
	tc = GetAllTagsCount()
	if tc[tagName] != 3 {
		t.Errorf("tag count after delete largest: got %d, want 3", tc[tagName])
	}

	// Verify CountTotal: 4 -> 3
	if total := CountTotal(); total != 3 {
		t.Errorf("total after delete: %d, want 3", total)
	}

	// List count must match CountTotal
	listed, _ = List(0, 0, 10)
	if len(listed) != int(CountTotal()) {
		t.Errorf("after delete: List=%d CountTotal=%d mismatch", len(listed), CountTotal())
	}

	// Search must NOT find deleted content
	_, total, _ := Search(largestUnique, "", 0, 0, 10)
	if total != 0 {
		t.Errorf("search found deleted content '%s': %d results, want 0", largestUnique, total)
	}

	// Search by tag should now find 3
	_, tagTotal, _ = Search("tag:"+tagName, "", 0, 0, 10)
	if tagTotal != 3 {
		t.Errorf("tag search after delete: %d, want 3", tagTotal)
	}

	// === Phase 3: Time-based cleanup of old messages ===
	config.MaxAgeInHours = 1
	defer func() { config.MaxAgeInHours = 0 }()

	// Make the remaining 3 messages 2 hours old
	twoHoursAgo := time.Now().Add(-2 * time.Hour).UnixMilli()
	for _, id := range ids[:3] {
		_, err := db.Exec(`UPDATE `+tenant("mailbox")+` SET Created = ? WHERE ID = ?`, twoHoursAgo, id)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Run prune via production code path
	pruneMessages()

	// Verify all messages cleaned up
	if total := CountTotal(); total != 0 {
		t.Errorf("total after prune: %d, want 0", total)
	}
	listed, _ = List(0, 0, 10)
	if len(listed) != 0 {
		t.Errorf("List after prune: %d messages, want 0", len(listed))
	}
	if len(listed) != int(CountTotal()) {
		t.Errorf("after prune: List=%d CountTotal=%d mismatch", len(listed), CountTotal())
	}

	// Search must find nothing
	_, total, _ = Search("batch-unique", "", 0, 0, 10)
	if total != 0 {
		t.Errorf("search after prune found deleted content: %d results, want 0", total)
	}

	// Tag count must be empty
	tc = GetAllTagsCount()
	if tc[tagName] != 0 {
		t.Errorf("tag count after prune: got %d, want 0", tc[tagName])
	}

	// === Phase 4: Verify with two same-tag emails ===
	// Store 2 fresh emails with the same tag
	msg1 := enmime.Builder().
		From("Sender", "sender@example.com").
		To("A", "a@example.com").
		Subject("two-tag test 1").
		Text([]byte("two-tag unique first"))

	env1, _ := msg1.Build()
	buf1 := new(bytes.Buffer)
	_ = env1.Encode(buf1)
	b1 := buf1.Bytes()
	newID1, _ := Store(&b1, nil)

	msg2 := enmime.Builder().
		From("Sender", "sender@example.com").
		To("B", "b@example.com").
		Subject("two-tag test 2").
		Text([]byte("two-tag unique second"))

	env2, _ := msg2.Build()
	buf2 := new(bytes.Buffer)
	_ = env2.Encode(buf2)
	b2 := buf2.Bytes()
	newID2, _ := Store(&b2, nil)

	// Batch-tag both
	SetMessageTags(newID1, []string{tagName})
	SetMessageTags(newID2, []string{tagName})

	// Read tag count: should be 2
	tc = GetAllTagsCount()
	if tc[tagName] != 2 {
		t.Errorf("two-tag count: got %d, want 2", tc[tagName])
	}

	// Read search results: both should be findable
	_, total, _ = Search("tag:"+tagName, "", 0, 0, 10)
	if total != 2 {
		t.Errorf("two-tag search: got %d, want 2", total)
	}

	// List count must match actual visible
	listed, _ = List(0, 0, 10)
	if len(listed) != 2 || len(listed) != int(CountTotal()) {
		t.Errorf("two-tag list: List=%d CountTotal=%d, want both 2", len(listed), CountTotal())
	}

	// Verify both IDs are in the list
	found := map[string]bool{}
	for _, m := range listed {
		found[m.ID] = true
	}
	if !found[newID1] || !found[newID2] {
		t.Errorf("not all messages in List: found %v", found)
	}
}
