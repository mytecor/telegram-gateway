package httpapi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/httpapi"
	"github.com/mytecor/telegram-gateway/internal/store"
	"github.com/mytecor/telegram-gateway/internal/testdb"

	"github.com/jackc/pgx/v5"
)

const (
	group   = -23
	channel = -1000000000012
	foreign = -1000000000013
)

func message(chat int64, id int, text string) client.Message {
	return client.Message{
		ID: strconv.Itoa(id), ChatID: strconv.FormatInt(chat, 10), AlbumID: "812", TopicID: "42",
		Text: text, PublishedAt: time.Unix(100, 0).UTC(),
	}
}

type fixture struct {
	media        *fakeFile
	unsubscribed map[int64]bool
}

func (f fixture) Chats(_ context.Context, _ bool) ([]client.Chat, error) {
	return []client.Chat{
		{ID: strconv.FormatInt(group, 10), AccountID: "1"},
		{ID: strconv.FormatInt(channel, 10), AccountID: "1"},
		{ID: strconv.FormatInt(foreign, 10), AccountID: "1"},
	}, nil
}
func (f fixture) Subscribe(_ context.Context, chat int64) (client.Chat, error) {
	if chat != group && chat != channel && chat != foreign {
		return client.Chat{}, httpapi.ErrUnavailable
	}
	return client.Chat{ID: strconv.FormatInt(chat, 10), AccountID: "1", Subscribed: true}, nil
}
func (f fixture) Unsubscribe(chat int64) {
	if f.unsubscribed != nil {
		f.unsubscribed[chat] = true
	}
}
func (f fixture) History(_ context.Context, chat int64, topic, before, _ int) ([]client.Message, int, error) {
	if topic != 0 && topic != 42 {
		return []client.Message{}, 0, nil
	}
	if before != 0 {
		return []client.Message{}, 0, nil
	}
	return []client.Message{message(chat, 7, "old caption")}, 7, nil
}
func (f fixture) Search(_ context.Context, chat int64, q string, topic, before, _ int) ([]client.Message, int, error) {
	if q != "rent" || topic != 42 {
		return nil, 0, fmt.Errorf("unexpected search")
	}
	if before == 0 {
		return []client.Message{message(chat, 8, "rent A")}, 8, nil
	}
	return []client.Message{message(chat, 7, "rent B")}, 0, nil
}
func (f fixture) Lookup(_ context.Context, chat int64, _ []int) ([]client.LookupResult, error) {
	if chat == group {
		return nil, httpapi.ErrUnavailable
	}
	m := message(chat, 7, "old caption")
	return []client.LookupResult{{ID: "7", Status: "found", Message: &m}, {ID: "9", Status: "missing"}}, nil
}
func (f fixture) Media(_ context.Context, _ int64, id int, media string) (httpapi.Attachment, error) {
	if id != 7 || (media != "video-5" && media != "photo-5") || f.media == nil {
		return nil, httpapi.ErrNotFound
	}
	copy := *f.media
	if media == "photo-5" {
		copy.meta.Kind, copy.meta.MIMEType = "photo", "image/jpeg"
	}
	return &copy, nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectError(t *testing.T, err error, status int, code string) {
	t.Helper()
	var response *client.Error
	if !errors.As(err, &response) || response.Status != status || code != response.Code {
		t.Fatalf("wanted %d %s, got %v", status, code, err)
	}
}

func TestTwoConsumers(t *testing.T) {
	ctx, db := testdb.Open(t)
	_, err := db.Pool.Exec(ctx, "CREATE TABLE apartment_projection(id text primary key, body text); CREATE TABLE apartment_cursor(cursor text NOT NULL)")
	must(t, err)
	access := []httpapi.Access{
		{Name: "apartments", Token: "fixture-a", Chats: []int64{group, channel}},
		{Name: "semantic", Token: "fixture-b", Chats: []int64{channel}},
	}
	server := httptest.NewServer(httpapi.New(db, fixture{}, access))
	t.Cleanup(server.Close)
	a, err := client.New(server.URL, "fixture-a", nil)
	must(t, err)
	b, err := client.New(server.URL, "fixture-b", nil)
	must(t, err)
	chats, err := b.Chats(ctx)
	must(t, err)
	if len(chats) != 1 || chats[0].ID != strconv.FormatInt(channel, 10) {
		t.Fatalf("unauthorized chat in list: %+v", chats)
	}
	filterA := client.Filter{ChatIDs: []string{strconv.FormatInt(group, 10), strconv.FormatInt(channel, 10)}}
	filterB := client.Filter{AccountIDs: []string{"1"}, Types: []client.EventType{client.Edited, client.Deleted}}
	startA, err := a.Events(ctx, client.EventQuery{Filter: filterA, From: "latest"})
	must(t, err)
	startB, err := b.Events(ctx, client.EventQuery{Filter: filterB, From: "latest"})
	must(t, err)
	chat := strconv.FormatInt(channel, 10)
	initial, err := a.History(ctx, chat, "42", "", 1)
	must(t, err)
	if len(initial.Messages) != 1 || initial.Messages[0].AlbumID != "812" || initial.NextBeforeID != "7" {
		t.Fatalf("invalid history: %+v", initial)
	}
	_, err = db.Pool.Exec(ctx, "INSERT INTO apartment_projection VALUES ('7',$1)", initial.Messages[0].Text)
	must(t, err)

	must(t, db.Apply(ctx, func(w *store.Writer) error {
		if err := w.Publish(1, group, 7, 0, client.Created, message(group, 7, "group")); err != nil {
			return err
		}
		if err := w.Publish(2, channel, 10, 101, client.Edited, message(channel, 10, "different account")); err != nil {
			return err
		}
		if err := w.Publish(1, channel, 7, 102, client.Edited, message(channel, 7, "fresh edit")); err != nil {
			return err
		}
		return w.Delete(1, channel, []int{9})
	}))
	must(t, db.Gap(ctx, 2, []int64{channel}, "test", "telegram_gap"))

	page, err := a.Events(ctx, client.EventQuery{Filter: filterA, Cursor: startA.NextCursor})
	must(t, err)
	if len(page.Events) != 5 || page.Events[0].ChatID == page.Events[1].ChatID {
		t.Fatalf("wanted ordered multi-chat events: %+v", page)
	}
	// The apartments fixture advances its projection and cursor in one transaction.
	must(t, pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "UPDATE apartment_projection SET body=$1 WHERE id=$2", page.Events[2].Message.Text, page.Events[2].MessageID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO apartment_cursor VALUES ($1)", page.NextCursor)
		return err
	}))
	var text, cursor string
	must(t, db.Pool.QueryRow(ctx, "SELECT body FROM apartment_projection WHERE id='7'").Scan(&text))
	must(t, db.Pool.QueryRow(ctx, "SELECT cursor FROM apartment_cursor").Scan(&cursor))
	if text != "fresh edit" || cursor != page.NextCursor {
		t.Fatalf("bad projection %q", text)
	}

	// The semantic fixture represents a sink behind an API. Apply the first
	// page, lose the checkpoint, then replay the same page idempotently.
	query := client.EventQuery{Filter: filterB, Cursor: startB.NextCursor, Limit: 1}
	first, err := b.Events(ctx, query)
	must(t, err)
	state := map[string]string{}
	delivered := map[string]bool{}
	apply := func(page client.EventPage) {
		for _, event := range page.Events {
			if delivered[event.ID] {
				continue
			}
			delivered[event.ID] = true
			switch event.Type {
			case client.Edited:
				state[event.MessageID] = event.Message.Text
			case client.Deleted:
				delete(state, event.MessageID)
			}
		}
	}
	apply(first)
	server.Close()
	restarted := httptest.NewServer(httpapi.New(db, fixture{}, access))
	t.Cleanup(restarted.Close)
	b, err = client.New(restarted.URL, "fixture-b", nil)
	must(t, err)
	again, err := b.Events(ctx, query)
	must(t, err)
	if !reflect.DeepEqual(first, again) || len(again.Events) != 1 || !again.HasMore || again.Events[0].AccountID != "1" {
		t.Fatalf("unexpected replay: %+v", again)
	}
	apply(again)
	next, err := b.Events(ctx, client.EventQuery{Filter: filterB, Cursor: again.NextCursor})
	must(t, err)
	apply(next)
	if state["7"] != "fresh edit" || len(next.Events) != 2 || next.Events[0].Type != client.Deleted || next.Events[1].Type != client.Resync {
		t.Fatalf("incorrect filtered projection: %+v, %+v", state, next)
	}
	_, err = b.Events(ctx, client.EventQuery{Filter: client.Filter{}, Cursor: next.NextCursor})
	expectError(t, err, 400, "cursor_scope_changed")
	must(t, db.Apply(ctx, func(w *store.Writer) error {
		return w.Publish(1, group, 12, 0, client.Created, message(group, 12, "filtered"))
	}))
	empty, err := b.Events(ctx, client.EventQuery{Filter: filterB, Cursor: next.NextCursor})
	must(t, err)
	if len(empty.Events) != 0 || empty.NextCursor == next.NextCursor {
		t.Fatalf("empty page did not advance: %+v", empty)
	}
	_, err = b.Events(ctx, client.EventQuery{Filter: client.Filter{ChatIDs: []string{strconv.FormatInt(group, 10)}}})
	expectError(t, err, 403, "chat_forbidden")

	search, err := b.Search(ctx, chat, "rent", "42", "", 1)
	must(t, err)
	second, err := b.Search(ctx, chat, "rent", "42", search.NextCursor, 1)
	must(t, err)
	if len(second.Messages) != 1 || second.Messages[0].ID != "7" {
		t.Fatalf("search pagination: %+v", second)
	}
	_, err = b.Search(ctx, chat, "different", "42", search.NextCursor, 1)
	expectError(t, err, 400, "cursor_scope_changed")
	_, err = b.Search(ctx, strconv.FormatInt(group, 10), "rent", "42", "", 1)
	expectError(t, err, 403, "chat_forbidden")
	known, err := b.Lookup(ctx, chat, []string{"7", "9"})
	must(t, err)
	if len(known) != 2 || known[0].Status != "found" || known[1].Status != "missing" {
		t.Fatalf("lookup: %+v", known)
	}
	a, err = client.New(restarted.URL, "fixture-a", nil)
	must(t, err)
	_, err = a.Lookup(ctx, strconv.FormatInt(group, 10), []string{"7"})
	expectError(t, err, 503, "chat_unavailable")

	newJournal := &store.Store{Pool: db.Pool, JournalID: "different", CursorKey: db.CursorKey}
	reset := httptest.NewServer(httpapi.New(newJournal, fixture{}, access))
	t.Cleanup(reset.Close)
	b, err = client.New(reset.URL, "fixture-b", nil)
	must(t, err)
	_, err = b.Events(ctx, client.EventQuery{Filter: filterB, Cursor: empty.NextCursor})
	expectError(t, err, 410, "resync_required")
}

type fakeFile struct {
	meta   client.Media
	bytes  []byte
	opened chan [2]int64
}

func (f *fakeFile) Metadata() client.Media { return f.meta }
func (f *fakeFile) Open(_ context.Context, start, length int64) (io.Reader, error) {
	f.opened <- [2]int64{start, length}
	if f.bytes == nil {
		out := make([]byte, length)
		for i := range out {
			out[i] = byte((start + int64(i)) % 251)
		}
		return bytes.NewReader(out), nil
	}
	return bytes.NewReader(f.bytes[start : start+length]), nil
}

func TestMediaHTTP(t *testing.T) {
	file := &fakeFile{meta: client.Media{Kind: "video", Size: 10, MIMEType: "video/mp4"}, bytes: []byte("0123456789"), opened: make(chan [2]int64, 4)}
	server := httptest.NewServer(httpapi.New(nil, fixture{media: file}, []httpapi.Access{{Name: "reader", Token: "ok", Chats: []int64{channel}}}))
	t.Cleanup(server.Close)
	c, err := client.New(server.URL, "ok", nil)
	must(t, err)
	ctx := context.Background()
	chat := strconv.FormatInt(channel, 10)
	for _, test := range []struct {
		media, span, body string
		code              int
		expected          [2]int64
	}{
		{"photo-5", "", "0123456789", 200, [2]int64{0, 10}},
		{"video-5", "bytes=2-5", "2345", 206, [2]int64{2, 4}},
		{"video-5", "bytes=-2", "89", 206, [2]int64{8, 2}},
	} {
		response, err := c.Media(ctx, chat, "7", test.media, test.span)
		must(t, err)
		payload, err := io.ReadAll(response.Body)
		response.Body.Close()
		must(t, err)
		if response.StatusCode != test.code || string(payload) != test.body || <-file.opened != test.expected {
			t.Fatalf("media status=%d bytes=%q", response.StatusCode, payload)
		}
		if test.span == "bytes=2-5" && response.Header.Get("Content-Range") != "bytes 2-5/10" {
			t.Fatal(response.Header)
		}
	}
	_, err = c.Media(ctx, chat, "7", "video-5", "bytes=0-1,3-4")
	expectError(t, err, http.StatusRequestedRangeNotSatisfiable, "range_not_satisfiable")
	_, err = c.Media(ctx, chat, "7", "other", "")
	expectError(t, err, 404, "media_not_found")
	_, err = c.Media(ctx, strconv.FormatInt(foreign, 10), "7", "video-5", "")
	expectError(t, err, 403, "chat_forbidden")
	if len(file.opened) != 0 {
		t.Fatal("denied request opened media")
	}
}

func TestLargeVideoRangeStreaming(t *testing.T) {
	const total = int64(250 << 20)
	file := &fakeFile{meta: client.Media{Kind: "video", Size: total, MIMEType: "video/mp4"}, opened: make(chan [2]int64, 4)}
	server := httptest.NewServer(httpapi.New(nil, fixture{media: file}, []httpapi.Access{{Name: "reader", Token: "ok", Chats: []int64{channel}}}))
	t.Cleanup(server.Close)
	c, err := client.New(server.URL, "ok", nil)
	must(t, err)
	ctx := context.Background()
	chat := strconv.FormatInt(channel, 10)

	// Unranged GET or oversized single-chunk Range (> 100 MiB) is rejected with 413.
	_, err = c.Media(ctx, chat, "7", "video-5", "")
	expectError(t, err, 413, "media_size_limit")
	_, err = c.Media(ctx, chat, "7", "video-5", fmt.Sprintf("bytes=0-%d", (100<<20)))
	expectError(t, err, 413, "media_size_limit")

	// HEAD reports total size without opening the file.
	headReq, err := http.NewRequestWithContext(ctx, http.MethodHead, server.URL+"/v1/chats/"+chat+"/messages/7/media/video-5", nil)
	must(t, err)
	headReq.Header.Set("Authorization", "Bearer ok")
	headResp, err := server.Client().Do(headReq)
	must(t, err)
	headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || headResp.Header.Get("Content-Length") != strconv.FormatInt(total, 10) || headResp.Header.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("unexpected HEAD response: status=%d headers=%v", headResp.StatusCode, headResp.Header)
	}

	// Ranged GET past the 100 MiB offset succeeds with 206 Partial Content.
	const offset = int64(200 << 20)
	const spanLen = int64(16)
	resp, err := c.Media(ctx, chat, "7", "video-5", fmt.Sprintf("bytes=%d-%d", offset, offset+spanLen-1))
	must(t, err)
	payload, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	must(t, err)
	wantRange := fmt.Sprintf("bytes %d-%d/%d", offset, offset+spanLen-1, total)
	if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != wantRange || int64(len(payload)) != spanLen {
		t.Fatalf("unexpected 206 response: status=%d range=%q len=%d", resp.StatusCode, resp.Header.Get("Content-Range"), len(payload))
	}
	if opened := <-file.opened; opened != [2]int64{offset, spanLen} {
		t.Fatalf("unexpected opened span: %v", opened)
	}
}

func TestSourceBindingsAndCommitOrder(t *testing.T) {
	ctx, db := testdb.Open(t)
	must(t, db.BindSources(ctx, 1, []int64{group, channel}, "first"))
	must(t, db.BindSources(ctx, 1, []int64{channel}, "removed"))
	must(t, db.BindSources(ctx, 1, []int64{group, channel}, "restored"))
	if err := db.BindSources(ctx, 2, []int64{group}, "wrong-account"); err == nil {
		t.Fatal("accepted a different account for the journal")
	}
	base, err := db.HighWater(ctx)
	must(t, err)
	gap, _, _, err := db.Page(ctx, 0, 100, store.PageFilter{Chats: []int64{group}})
	must(t, err)
	if len(gap) != 1 || gap[0].Type != client.Resync || gap[0].Reason != "source_reenabled" {
		t.Fatalf("restored source needs reconciliation: %+v", gap)
	}

	pending := make(chan struct{})
	release := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- db.Apply(ctx, func(w *store.Writer) error {
			if err := w.Publish(1, group, 10, 0, client.Created, message(group, 10, "pending")); err != nil {
				return err
			}
			close(pending)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-pending:
	case err := <-first:
		t.Fatalf("first transaction failed: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	second := make(chan error, 1)
	go func() {
		second <- db.Apply(ctx, func(w *store.Writer) error {
			return w.Publish(1, channel, 11, 0, client.Created, message(channel, 11, "later"))
		})
	}()
	page, next, _, err := db.Page(ctx, base, 100, store.PageFilter{Chats: []int64{group, channel}})
	must(t, err)
	if len(page) != 0 || next != base {
		t.Fatalf("uncommitted page: %+v, %d", page, next)
	}
	close(release)
	must(t, <-first)
	must(t, <-second)
	page, _, _, err = db.Page(ctx, next, 100, store.PageFilter{Chats: []int64{group, channel}})
	must(t, err)
	if len(page) != 2 || page[0].MessageID != "10" || page[1].MessageID != "11" {
		t.Fatalf("unexpected commit order: %+v", page)
	}
}

func TestDynamicSubscriptionsAndWildcardACL(t *testing.T) {
	ctx, db := testdb.Open(t)
	unsub := make(map[int64]bool)
	access := []httpapi.Access{
		{Name: "wildcard", Token: "fixture-wild", AllowAll: true, DenyChats: []int64{foreign}},
		{Name: "static", Token: "fixture-static", Chats: []int64{channel}},
	}
	server := httptest.NewServer(httpapi.New(db, fixture{unsubscribed: unsub}, access))
	t.Cleanup(server.Close)

	wild, err := client.New(server.URL, "fixture-wild", nil)
	must(t, err)
	stat, err := client.New(server.URL, "fixture-static", nil)
	must(t, err)

	// Wildcard client sees group and channel (not denied foreign), both initially unsubscribed.
	chats, err := wild.Chats(ctx)
	must(t, err)
	if len(chats) != 2 || chats[0].Subscribed || chats[1].Subscribed {
		t.Fatalf("unexpected wildcard chats: %+v", chats)
	}

	// Denied chat is forbidden for subscribe.
	_, err = wild.Subscribe(ctx, strconv.FormatInt(foreign, 10))
	expectError(t, err, 403, "chat_forbidden")

	// Static client cannot subscribe to unauthorized chat.
	_, err = stat.Subscribe(ctx, strconv.FormatInt(group, 10))
	expectError(t, err, 403, "chat_forbidden")

	// Wildcard client subscribes to group and channel.
	sub, err := wild.Subscribe(ctx, strconv.FormatInt(group, 10))
	must(t, err)
	if !sub.Subscribed || sub.ID != strconv.FormatInt(group, 10) {
		t.Fatalf("unexpected subscribe response: %+v", sub)
	}
	_, err = wild.Subscribe(ctx, strconv.FormatInt(channel, 10))
	must(t, err)

	// Chats now report subscribed=true.
	chats, err = wild.Chats(ctx)
	must(t, err)
	if len(chats) != 2 || !chats[0].Subscribed || !chats[1].Subscribed {
		t.Fatalf("expected subscribed chats: %+v", chats)
	}

	// Events with empty filter receive events from dynamically subscribed chats.
	start, err := wild.Events(ctx, client.EventQuery{From: "latest"})
	must(t, err)
	must(t, db.Apply(ctx, func(w *store.Writer) error {
		if err := w.Publish(1, group, 20, 0, client.Created, message(group, 20, "dynamic group")); err != nil {
			return err
		}
		return w.Publish(1, foreign, 21, 0, client.Created, message(foreign, 21, "denied"))
	}))
	page, err := wild.Events(ctx, client.EventQuery{Cursor: start.NextCursor})
	must(t, err)
	if len(page.Events) != 1 || page.Events[0].ChatID != strconv.FormatInt(group, 10) {
		t.Fatalf("unexpected dynamic events: %+v", page)
	}

	// Unsubscribing from channel keeps it active in backend because static client still uses it.
	must(t, wild.Unsubscribe(ctx, strconv.FormatInt(channel, 10)))
	if unsub[channel] {
		t.Fatal("channel should remain active while static client uses it")
	}

	// Unsubscribing from group deactivates it in backend because no other client uses it.
	must(t, wild.Unsubscribe(ctx, strconv.FormatInt(group, 10)))
	if !unsub[group] {
		t.Fatal("group should be deactivated after last client unsubscribes")
	}

	// Re-subscribing to group emits source_reenabled resync_required event.
	_, err = wild.Subscribe(ctx, strconv.FormatInt(group, 10))
	must(t, err)
	resyncPage, _, _, err := db.Page(ctx, 0, 100, store.PageFilter{Chats: []int64{group}})
	must(t, err)
	foundResync := false
	for _, ev := range resyncPage {
		if ev.Type == client.Resync && ev.Reason == "source_reenabled" {
			foundResync = true
		}
	}
	if !foundResync {
		t.Fatalf("expected source_reenabled resync event, got: %+v", resyncPage)
	}

	// Subscriptions persist across restart via AllSubscribedChats.
	allSub, err := db.AllSubscribedChats(ctx)
	must(t, err)
	if !reflect.DeepEqual(allSub, []int64{group}) {
		t.Fatalf("unexpected persisted subscriptions: %v", allSub)
	}
}

func (fixture) ChatInfo(_ context.Context, chat int64) (client.ChatInfo, error) {
	return client.ChatInfo{ChatID: strconv.FormatInt(chat, 10), About: "example"}, nil
}
func (fixture) AuthorProfile(_ context.Context, _ int64, id int) (client.AuthorProfile, error) {
	if id != 7 {
		return client.AuthorProfile{}, httpapi.ErrNoAuthor
	}
	return client.AuthorProfile{AuthorID: "123", About: "bio"}, nil
}
func (fixture) CheckInvite(_ context.Context, chat int64, hash string) (bool, error) {
	return chat == group && hash == "a-B_c", nil
}

func TestChatMetadata(t *testing.T) {
	ctx := t.Context()
	srv := httptest.NewServer(httpapi.New(nil, fixture{}, []httpapi.Access{{Name: "test", Token: "key", AllowAll: true, DenyChats: []int64{foreign}}}))
	defer srv.Close()
	c, err := client.New(srv.URL, "key", nil)
	must(t, err)
	info, err := c.ChatInfo(ctx, "-23")
	must(t, err)
	if info.ChatID != "-23" || info.About != "example" {
		t.Fatal(info)
	}
	author, err := c.AuthorProfile(ctx, "-23", "7")
	must(t, err)
	if author.AuthorID != "123" || author.About != "bio" {
		t.Fatal(author)
	}
	ok, err := c.CheckInvite(ctx, "-23", "a-B_c")
	must(t, err)
	if !ok {
		t.Fatal("missing match")
	}
	_, err = c.CheckInvite(ctx, "-23", "https://t.me/+abc")
	expectError(t, err, 400, "invalid_invite_hash")
	_, err = c.AuthorProfile(ctx, "-23", "0")
	expectError(t, err, 400, "invalid_message_id")
	_, err = c.AuthorProfile(ctx, "-23", "8")
	expectError(t, err, 404, "author_not_found")
	denied := strconv.FormatInt(foreign, 10)
	_, err = c.AuthorProfile(ctx, denied, "7")
	expectError(t, err, 403, "chat_forbidden")
	_, err = c.ChatInfo(ctx, denied)
	expectError(t, err, 403, "chat_forbidden")
	_, err = c.CheckInvite(ctx, denied, "abc")
	expectError(t, err, 403, "chat_forbidden")
}
