package mtproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/httpapi"
	"github.com/mytecor/telegram-gateway/internal/store"
	"github.com/mytecor/telegram-gateway/internal/testdb"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
)

type scriptedDifference struct {
	from  int
	first tg.UpdatesDifferenceClass
	seen  chan int
}

func (d scriptedDifference) UpdatesGetState(context.Context) (*tg.UpdatesState, error) {
	return nil, fmt.Errorf("should load persistent state")
}
func (d scriptedDifference) UpdatesGetChannelDifference(context.Context, *tg.UpdatesGetChannelDifferenceRequest) (tg.UpdatesChannelDifferenceClass, error) {
	return nil, fmt.Errorf("unexpected channel")
}

func (d scriptedDifference) UpdatesGetDifference(_ context.Context, r *tg.UpdatesGetDifferenceRequest) (tg.UpdatesDifferenceClass, error) {
	d.seen <- r.Pts
	if d.from == r.Pts {
		return d.first, nil
	}
	return &tg.UpdatesDifferenceEmpty{Date: 123, Seq: 1}, nil
}

func checked(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestGotdReplayAcrossFailedCommit(t *testing.T) {
	ctx, db := testdb.Open(t)
	storage := stateStorage{db.Pool}
	checked(t, storage.SetState(ctx, 1, updates.State{Pts: 100, Date: 123, Seq: 1}))
	b := &Backend{db: db, account: 1, sources: map[int64]source{-23: {}}}
	_, err := db.Pool.Exec(ctx, `
		CREATE FUNCTION fail_fixture_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'injected commit failure';
		END;
		$$;
		CREATE CONSTRAINT TRIGGER fail_event AFTER INSERT ON events
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_fixture_write();`)
	checked(t, err)
	message := &tg.Message{ID: 7, PeerID: &tg.PeerChat{ChatID: 23}, Date: 100, EditDate: 200, Message: "fresh"}
	rpc := scriptedDifference{from: 100, seen: make(chan int, 10), first: &tg.UpdatesDifference{
		OtherUpdates: []tg.UpdateClass{
			&tg.UpdateEditMessage{Message: message, Pts: 101, PtsCount: 1},
			&tg.UpdateDeleteMessages{Messages: []int{8}, Pts: 102, PtsCount: 1},
		},
		State: tg.UpdatesState{Pts: 102, Date: 123, Seq: 1},
	}}
	_, err = db.Observe(ctx, 1, -23, []int{8})
	checked(t, err)
	recoverUpdates := func() error {
		return updates.New(updates.Config{
			Handler: b.dispatcher(), Storage: storage, AccessHasher: storage, UserAccessHasher: storage,
			StopOnApplyError: true,
		}).Run(ctx, rpc, 1, updates.AuthOptions{})
	}
	verify := func(pts int, kinds ...client.EventType) {
		t.Helper()
		state, found, err := storage.GetState(ctx, 1)
		checked(t, err)
		if !found || state.Pts != pts {
			t.Fatalf("stored pts: %+v", state)
		}
		page, _, _, err := db.Page(ctx, 0, 100, store.PageFilter{Chats: []int64{-23}})
		checked(t, err)
		if len(page) != len(kinds) {
			t.Fatalf("journal: %+v", page)
		}
		for i, kind := range kinds {
			if page[i].Type != kind {
				t.Fatalf("journal: %+v", page)
			}
		}
	}
	err = recoverUpdates()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("manager should stop at failed event commit: %v", err)
	}
	verify(100)
	_, err = db.Pool.Exec(ctx, `
		DROP TRIGGER fail_event ON events;
		CREATE CONSTRAINT TRIGGER fail_checkpoint AFTER UPDATE ON update_state
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_fixture_write();`)
	checked(t, err)
	err = recoverUpdates()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("manager should stop at failed checkpoint: %v", err)
	}
	verify(100, client.Edited, client.Deleted)

	_, err = db.Pool.Exec(ctx, "DROP TRIGGER fail_checkpoint ON update_state")
	checked(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- updates.New(updates.Config{
			Handler: b.dispatcher(), Storage: storage, AccessHasher: storage, UserAccessHasher: storage,
			StopOnApplyError: true,
		}).Run(runCtx, rpc, 1, updates.AuthOptions{})
	}()
	for {
		state, _, err := storage.GetState(ctx, 1)
		checked(t, err)
		if state.Pts == 102 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("manager stopped prematurely: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	<-done
	verify(102, client.Edited, client.Deleted)
	for i := 0; i < 3; i++ {
		select {
		case pts := <-rpc.seen:
			if pts != 100 {
				t.Fatalf("unexpected recovery position: %d", pts)
			}
		default:
			t.Fatalf("only %d recovery requests", i)
		}
	}
}

type fixtureRPC func(context.Context, bin.Encoder, bin.Decoder) error

func (f fixtureRPC) Invoke(ctx context.Context, in bin.Encoder, out bin.Decoder) error {
	return f(ctx, in, out)
}

func TestLookupChecksActualChatAndKnownDeletes(t *testing.T) {
	ctx, db := testdb.Open(t)
	member := true
	rpc := fixtureRPC(func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
		switch r := in.(type) {
		case *tg.MessagesGetFullChatRequest:
			out.(*tg.MessagesChatFull).Chats = []tg.ChatClass{&tg.Chat{ID: r.ChatID, Left: !member}}
		case *tg.MessagesGetMessagesRequest:
			out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{
				&tg.Message{ID: 7, PeerID: &tg.PeerChat{ChatID: 23}, Message: "public"},
				&tg.Message{ID: 8, PeerID: &tg.PeerChat{ChatID: 24}, Message: "different chat"},
				&tg.Message{ID: 9, PeerID: &tg.PeerChat{ChatID: 23}, Message: "stale result"},
			}}
		default:
			return fmt.Errorf("unexpected request %T", r)
		}
		return nil
	})
	b := &Backend{api: tg.NewClient(rpc), db: db, account: 1, sources: map[int64]source{-23: {peer: &tg.InputPeerChat{ChatID: 23}}}}
	checked(t, db.Apply(ctx, func(w *store.Writer) error { return w.Delete(1, 0, []int{9}) }))
	results, err := b.Lookup(ctx, -23, []int{7, 8, 9})
	checked(t, err)
	if results[0].Message == nil || results[0].Message.Text != "public" || results[1].Status != "missing" || results[1].Message != nil || results[2].Status != "missing" {
		t.Fatalf("lookup: %+v", results)
	}
	journal, _, _, err := db.Page(ctx, 0, 100, store.PageFilter{Chats: []int64{-23}})
	checked(t, err)
	if len(journal) != 1 || journal[0].Type != client.Deleted || journal[0].MessageID != "9" {
		t.Fatalf("unrouted deletion: %+v", journal)
	}
	member = false
	results, err = b.Lookup(ctx, -23, []int{7})
	if results != nil || !errors.Is(err, httpapi.ErrUnavailable) {
		t.Fatalf("expected inaccessible for whole chat: %+v %v", results, err)
	}
}

func TestNormalizeMessageAndMedia(t *testing.T) {
	message := &tg.Message{ID: 100, PeerID: &tg.PeerChannel{ChannelID: 12}, FromID: &tg.PeerUser{UserID: 13},
		Date: 123, EditDate: 124, Message: "caption", GroupedID: 87,
		ReplyTo:  &tg.MessageReplyHeader{ForumTopic: true, ReplyToMsgID: 99, ReplyToTopID: 42},
		Entities: []tg.MessageEntityClass{&tg.MessageEntityTextURL{Offset: 0, Length: 7, URL: "https://example.org"}},
		Media: &tg.MessageMediaPhoto{Photo: &tg.Photo{ID: 5, AccessHash: 987, FileReference: []byte("private"), DCID: 2, Sizes: []tg.PhotoSizeClass{
			&tg.PhotoSize{Type: "m", Size: 200, W: 50, H: 50}, &tg.PhotoSizeProgressive{Type: "x", Sizes: []int{100, 400}, W: 100, H: 100},
		}}},
	}
	m := normalize(message, true)
	if m.ID != "100" || m.ChatID != "-1000000000012" || m.AuthorID != "13" || m.TopicID != "42" || m.AlbumID != "87" ||
		m.ReplyToID != "99" || m.EditedAt == nil || len(m.Entities) != 1 || m.Entities[0].URL != "https://example.org" ||
		len(m.Media) != 1 || m.Media[0].ID != "photo-5-x" || m.Media[0].Size != 400 {
		t.Fatalf("bad normalization: %+v", m)
	}
	data, err := json.Marshal(m)
	checked(t, err)
	var parsed map[string]any
	checked(t, json.Unmarshal(data, &parsed))
	expected := map[string]any{"media_id": "photo-5-x", "kind": "photo", "mime_type": "image/jpeg", "size": float64(400), "width": float64(100), "height": float64(100)}
	media := parsed["media"].([]any)
	if !reflect.DeepEqual(media[0], expected) {
		t.Fatalf("unexpected public file metadata: %s", data)
	}
}

func TestFileReaderReadsRangeAndCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := int64((1 << 20) - 100)
	r := &fileReader{ctx: ctx, pos: start, end: start + 150}
	calls := 0
	r.get = func(offset int64, limit int) ([]byte, error) {
		expect := []int64{(1 << 20) - 1024, 1 << 20}
		if calls >= len(expect) || offset != expect[calls] || limit != 1024 {
			t.Fatalf("unexpected Telegram span: %d %d", offset, limit)
		}
		calls++
		body := make([]byte, limit)
		for i := range body {
			body[i] = byte(offset + int64(i))
		}
		return body, nil
	}
	got, err := io.ReadAll(r)
	checked(t, err)
	if len(got) != 150 || got[0] != byte(start) || got[149] != byte(start+149) || calls != 2 {
		t.Fatalf("invalid bytes or Telegram reads: %d, %d", len(got), calls)
	}

	started := make(chan struct{})
	r = &fileReader{ctx: ctx, pos: 3, end: 9, get: func(int64, int) ([]byte, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	done := make(chan error, 1)
	go func() { _, err := io.ReadAll(r); done <- err }()
	<-started
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSessionIsPrivateAndLocked(t *testing.T) {
	dir := t.TempDir() + "/account"
	s, unlock, err := lockSession(dir)
	checked(t, err)
	defer unlock()
	if _, closeOther, err := lockSession(dir); err == nil {
		closeOther()
		t.Fatal("session lock let a second process in")
	}
	checked(t, s.StoreSession(context.Background(), []byte("fixture session")))
	stored, err := s.LoadSession(context.Background())
	checked(t, err)
	if string(stored) != "fixture session" {
		t.Fatalf("session contents: %q", stored)
	}
}

func TestUnrecoverableGapIsDurableBeforeGotdSeesIt(t *testing.T) {
	ctx, db := testdb.Open(t)
	rpc := fixtureRPC(func(_ context.Context, request bin.Encoder, response bin.Decoder) error {
		if _, ok := request.(*tg.UpdatesGetDifferenceRequest); !ok {
			return fmt.Errorf("unexpected request %T", request)
		}
		response.(*tg.UpdatesDifferenceBox).Difference = &tg.UpdatesDifferenceTooLong{Pts: 110}
		return nil
	})
	b := &Backend{db: db, account: 1, sources: map[int64]source{-23: {}}}
	run, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	g := gapAPI{Client: tg.NewClient(rpc), backend: b, stop: stop}
	_, err := db.Pool.Exec(ctx, "ALTER TABLE events ADD CONSTRAINT fixture_blocks_gap CHECK (type<>'resync_required')")
	checked(t, err)
	request := &tg.UpdatesGetDifferenceRequest{Pts: 100}
	if _, err := g.UpdatesGetDifference(run, request); err == nil || context.Cause(run) == nil {
		t.Fatal("gap result was accepted even though it could not be journaled")
	}
	_, err = db.Pool.Exec(ctx, "ALTER TABLE events DROP CONSTRAINT fixture_blocks_gap")
	checked(t, err)
	g.stop = func(err error) { t.Errorf("unexpected cancellation: %v", err) }
	for range 2 {
		_, err := g.UpdatesGetDifference(ctx, request)
		checked(t, err)
	}
	page, _, _, err := db.Page(ctx, 0, 100, store.PageFilter{Chats: []int64{-23}, Types: []string{"message.edited"}})
	checked(t, err)
	if len(page) != 1 || page[0].Type != client.Resync || page[0].Reason != "telegram_gap" {
		t.Fatalf("missing or duplicate gap signal: %+v", page)
	}
}

func TestChatMetadataScope(t *testing.T) {
	ctx, db := testdb.Open(t)
	const chat int64 = store.ChannelBase - 12
	authorCalls := 0
	rpc := fixtureRPC(func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
		switch r := in.(type) {
		case *tg.ChannelsGetFullChannelRequest:
			*out.(*tg.MessagesChatFull) = tg.MessagesChatFull{FullChat: &tg.ChannelFull{ID: 12, About: "description"}, Chats: []tg.ChatClass{&tg.Channel{ID: 13, Username: "other"}, &tg.Channel{ID: 12, Username: "target"}}}
		case *tg.ChannelsGetMessagesRequest:
			out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{
				&tg.Message{ID: 7, PeerID: &tg.PeerChannel{ChannelID: 12}, FromID: &tg.PeerUser{UserID: 54}},
				&tg.Message{ID: 8, PeerID: &tg.PeerChannel{ChannelID: 13}, FromID: &tg.PeerUser{UserID: 55}},
				&tg.Message{ID: 9, PeerID: &tg.PeerChannel{ChannelID: 12}, Post: true},
				&tg.Message{ID: 10, PeerID: &tg.PeerChannel{ChannelID: 12}, FromID: &tg.PeerUser{UserID: 54}},
			}}
		case *tg.UsersGetFullUserRequest:
			authorCalls++
			ref := r.ID.(*tg.InputUserFromMessage)
			if ref.MsgID != 7 || ref.UserID != 54 || ref.Peer.(*tg.InputPeerChannel).ChannelID != 12 {
				t.Fatal("wrong author scope")
			}
			*out.(*tg.UsersUserFull) = tg.UsersUserFull{FullUser: tg.UserFull{ID: 54, About: "bio"}, Users: []tg.UserClass{&tg.User{ID: 55}, &tg.User{ID: 54, Username: "writer"}}}
		case *tg.MessagesCheckChatInviteRequest:
			id := int64(12)
			if r.Hash != "correct" {
				id = 13
			}
			out.(*tg.ChatInviteBox).ChatInvite = &tg.ChatInviteAlready{Chat: &tg.Channel{ID: id}}
		default:
			return fmt.Errorf("unexpected RPC %T", r)
		}
		return nil
	})
	b := &Backend{api: tg.NewClient(rpc), db: db, account: 1, sources: map[int64]source{chat: {peer: &tg.InputPeerChannel{ChannelID: 12}}}}
	checked(t, db.Apply(ctx, func(w *store.Writer) error { return w.Delete(1, chat, []int{10}) }))
	info, err := b.ChatInfo(ctx, chat)
	checked(t, err)
	if info.Username != "target" || info.About != "description" {
		t.Fatal(info)
	}
	profile, err := b.AuthorProfile(ctx, chat, 7)
	checked(t, err)
	if profile.Username != "writer" || profile.About != "bio" {
		t.Fatal(profile)
	}
	for _, id := range []int{8, 9, 10} {
		if _, err := b.AuthorProfile(ctx, chat, id); !errors.Is(err, httpapi.ErrNoAuthor) {
			t.Fatalf("unexpected author for %d: %v", id, err)
		}
	}
	if authorCalls != 1 {
		t.Fatalf("profile requests: %d", authorCalls)
	}
	for _, hash := range []string{"correct", "other"} {
		ok, err := b.CheckInvite(ctx, chat, hash)
		checked(t, err)
		if ok != (hash == "correct") {
			t.Fatalf("wrong result for %s", hash)
		}
	}
}
