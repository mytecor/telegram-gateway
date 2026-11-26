package mtproto

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/httpapi"
	"github.com/mytecor/telegram-gateway/internal/store"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/query/dialogs"
	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/sync/errgroup"
)

type Backend struct {
	client  *telegram.Client
	api     *tg.Client
	db      *store.Store
	state   stateStorage
	account int64
	mu      sync.RWMutex
	sources map[int64]source
}

func (b *Backend) sourceIDs() []int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return slices.Sorted(maps.Keys(b.sources))
}

func (b *Backend) getSource(chat int64) (source, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	s, ok := b.sources[chat]
	return s, ok
}

func (b *Backend) hasSource(chat int64) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	_, ok := b.sources[chat]
	return ok
}

type source struct {
	chat  client.Chat
	peer  tg.InputPeerClass
	forum bool
}

func Serve(ctx context.Context, cfg Config, db *store.Store, ids []int64, ready func(context.Context, *Backend) error) error {
	session, unlock, err := lockSession(cfg.SessionDir)
	if err != nil {
		return err
	}
	defer unlock()
	unlockDB, err := db.LockServe(ctx)
	if err != nil {
		return err
	}
	defer unlockDB()

	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	b := &Backend{db: db, state: stateStorage{db.Pool}, sources: make(map[int64]source)}
	dispatch := b.dispatcher()
	state := b.state
	runID := decimal(time.Now().UnixNano())
	resync := func(chat int64, key, reason string) {
		chats := b.sourceIDs()
		if chat != 0 {
			if !b.hasSource(chat) {
				return
			}
			chats = []int64{chat}
		}
		if len(chats) == 0 {
			return
		}
		if err := db.Gap(ctx, b.account, chats, key, reason); err != nil {
			stop(fmt.Errorf("record Telegram gap: %w", err))
		}
	}
	manager := updates.New(updates.Config{
		Handler: dispatch, Storage: state, AccessHasher: state, UserAccessHasher: state,
		StopOnApplyError: true, MaxChannelDifferenceConcurrency: 2,
		OnLoadUserStateFailed: func() { resync(0, "initial:"+runID, "update_state_missing") },
		OnLoadChannelStateFailed: func(channel int64) {
			resync(store.ChannelBase-channel, "missing_hash:"+runID, "channel_state_unavailable")
		},
	})
	tgClient := newTelegramClient(cfg, telegram.Options{
		SessionStorage: session, UpdateHandler: manager,
		Middlewares: []telegram.Middleware{retryFloodWait()},
	})
	b.client, b.api = tgClient, tgClient.API()
	err = tgClient.Run(ctx, func(ctx context.Context) error {
		status, err := tgClient.Auth().Status(ctx)
		if err != nil {
			return err
		}
		if !status.Authorized {
			return fmt.Errorf("Telegram is not authorized, run login")
		}
		b.account = status.User.ID
		if err := db.BindSources(ctx, b.account, ids, runID); err != nil {
			return err
		}
		if err := b.discover(ctx, ids, state); err != nil {
			return err
		}
		rpc := gapAPI{Client: b.api, backend: b, stop: stop}
		work, running := errgroup.WithContext(ctx)
		started := make(chan struct{})
		work.Go(func() error {
			err := manager.Run(running, rpc, b.account, updates.AuthOptions{OnStart: func(context.Context) { close(started) }})
			if err == nil && running.Err() == nil {
				return fmt.Errorf("Telegram update manager stopped")
			}
			return err
		})
		work.Go(func() error {
			select {
			case <-started:
				return ready(running, b)
			case <-running.Done():
				return running.Err()
			}
		})
		return work.Wait()
	})
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

func retryFloodWait() telegram.Middleware {
	return telegram.MiddlewareFunc(func(inv tg.Invoker) telegram.InvokeFunc {
		return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			for {
				err := inv.Invoke(ctx, input, output)
				delay, ok := tgerr.AsFloodWait(err)
				if !ok {
					return err
				}
				if err := wait(ctx, delay); err != nil {
					return err
				}
			}
		}
	})
}

func (b *Backend) sourceFromDialog(ctx context.Context, id int64, item dialogs.Elem, dialog *tg.Dialog, storage stateStorage) (source, error) {
	s := source{
		chat: client.Chat{ID: decimal(id), AccountID: decimal(b.account)},
		peer: item.Peer,
	}
	switch peer := dialog.Peer.(type) {
	case *tg.PeerChat:
		if chat, ok := item.Entities.Chats()[peer.ChatID]; ok {
			s.chat.Title = chat.Title
		}
	case *tg.PeerChannel:
		if channel, ok := item.Entities.Channels()[peer.ChannelID]; ok {
			s.chat.Title, s.forum = channel.Title, channel.Forum
		}
		input, ok := item.Peer.(*tg.InputPeerChannel)
		if !ok {
			return s, fmt.Errorf("no input peer for channel %s", s.chat.ID)
		}
		if storage.db != nil {
			if err := storage.SetChannelAccessHash(ctx, b.account, peer.ChannelID, input.AccessHash); err != nil {
				return s, err
			}
			_, exists, err := storage.GetChannelPts(ctx, b.account, peer.ChannelID)
			if err != nil {
				return s, err
			}
			if !exists && dialog.Pts > 0 {
				if err := b.db.Gap(ctx, b.account, []int64{id}, fmt.Sprintf("initial_channel:%d", dialog.Pts), "channel_state_missing"); err != nil {
					return s, err
				}
				if err := storage.SetChannelPts(ctx, b.account, peer.ChannelID, dialog.Pts); err != nil {
					return s, err
				}
			}
		}
	}
	return s, nil
}

func (b *Backend) discover(ctx context.Context, ids []int64, storage stateStorage) error {
	b.mu.Lock()
	for _, id := range ids {
		s := source{chat: client.Chat{ID: decimal(id), AccountID: decimal(b.account)}}
		if store.IsBasic(id) {
			s.peer = &tg.InputPeerChat{ChatID: -id}
		}
		b.sources[id] = s
	}
	b.mu.Unlock()
	if len(ids) == 0 {
		return nil
	}
	iter := dialogs.NewQueryBuilder(b.api).GetDialogs().BatchSize(100).Iter()
	for iter.Next(ctx) {
		item := iter.Value()
		dialog, ok := item.Dialog.(*tg.Dialog)
		if !ok {
			continue
		}
		id := dialogID(dialog.Peer)
		if !b.hasSource(id) {
			continue
		}
		s, err := b.sourceFromDialog(ctx, id, item, dialog, storage)
		if err != nil {
			return err
		}
		b.mu.Lock()
		b.sources[id] = s
		b.mu.Unlock()
	}
	return iter.Err()
}

func (b *Backend) Chats(ctx context.Context, includeDialogs bool) ([]client.Chat, error) {
	if !includeDialogs {
		b.mu.RLock()
		defer b.mu.RUnlock()
		chats := make([]client.Chat, 0, len(b.sources))
		for _, id := range slices.Sorted(maps.Keys(b.sources)) {
			chats = append(chats, b.sources[id].chat)
		}
		return chats, nil
	}
	found := make(map[int64]client.Chat)
	b.mu.RLock()
	for id, src := range b.sources {
		found[id] = src.chat
	}
	b.mu.RUnlock()
	iter := dialogs.NewQueryBuilder(b.api).GetDialogs().BatchSize(100).Iter()
	for iter.Next(ctx) {
		item := iter.Value()
		dialog, ok := item.Dialog.(*tg.Dialog)
		if !ok {
			continue
		}
		id := dialogID(dialog.Peer)
		if id >= 0 {
			continue
		}
		chat := client.Chat{ID: decimal(id), AccountID: decimal(b.account)}
		switch peer := dialog.Peer.(type) {
		case *tg.PeerChat:
			if c, ok := item.Entities.Chats()[peer.ChatID]; ok {
				chat.Title = c.Title
			}
		case *tg.PeerChannel:
			if c, ok := item.Entities.Channels()[peer.ChannelID]; ok {
				chat.Title = c.Title
			}
		}
		found[id] = chat
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	chats := make([]client.Chat, 0, len(found))
	for _, id := range slices.Sorted(maps.Keys(found)) {
		chats = append(chats, found[id])
	}
	return chats, nil
}

func (b *Backend) Subscribe(ctx context.Context, chatID int64) (client.Chat, error) {
	if src, ok := b.getSource(chatID); ok && src.peer != nil {
		return src.chat, nil
	}
	iter := dialogs.NewQueryBuilder(b.api).GetDialogs().BatchSize(100).Iter()
	for iter.Next(ctx) {
		item := iter.Value()
		dialog, ok := item.Dialog.(*tg.Dialog)
		if !ok {
			continue
		}
		if dialogID(dialog.Peer) != chatID {
			continue
		}
		s, err := b.sourceFromDialog(ctx, chatID, item, dialog, b.state)
		if err != nil {
			return client.Chat{}, err
		}
		b.mu.Lock()
		b.sources[chatID] = s
		b.mu.Unlock()
		return s.chat, nil
	}
	if err := iter.Err(); err != nil {
		return client.Chat{}, telegramError(err)
	}
	return client.Chat{}, httpapi.ErrUnavailable
}

func (b *Backend) Unsubscribe(chatID int64) {
	b.mu.Lock()
	delete(b.sources, chatID)
	b.mu.Unlock()
}

func (b *Backend) dispatcher() telegram.UpdateHandlerFunc {
	return func(ctx context.Context, value tg.UpdatesClass) error {
		var batch []tg.UpdateClass
		switch update := value.(type) {
		case *tg.Updates:
			batch = update.Updates
		case *tg.UpdatesCombined:
			batch = update.Updates
		case *tg.UpdateShort:
			batch = []tg.UpdateClass{update.Update}
		}
		var writes []func(*store.Writer) error
		publish := func(raw tg.MessageClass, pts int, kind client.EventType) {
			m, ok := raw.(*tg.Message)
			if !ok {
				return
			}
			chat := dialogID(m.PeerID)
			src, exists := b.getSource(chat)
			if exists {
				message := normalize(m, src.forum)
				writes = append(writes, func(w *store.Writer) error {
					return w.Publish(b.account, chat, m.ID, pts, kind, message)
				})
			}
		}
		for _, update := range batch {
			switch u := update.(type) {
			case *tg.UpdateNewMessage:
				publish(u.Message, u.Pts, client.Created)
			case *tg.UpdateNewChannelMessage:
				publish(u.Message, u.Pts, client.Created)
			case *tg.UpdateEditMessage:
				publish(u.Message, u.Pts, client.Edited)
			case *tg.UpdateEditChannelMessage:
				publish(u.Message, u.Pts, client.Edited)
			case *tg.UpdateDeleteMessages:
				writes = append(writes, func(w *store.Writer) error { return w.Delete(b.account, 0, u.Messages) })
			case *tg.UpdateDeleteChannelMessages:
				chat := int64(store.ChannelBase) - u.ChannelID
				if b.hasSource(chat) {
					writes = append(writes, func(w *store.Writer) error { return w.Delete(b.account, chat, u.Messages) })
				}
			}
		}
		if len(writes) == 0 {
			return nil
		}
		return b.db.Apply(ctx, func(w *store.Writer) error {
			for _, write := range writes {
				if err := write(w); err != nil {
					return err
				}
			}
			return nil
		})
	}
}

// gotd can checkpoint a TooLong response before invoking its callback. Record
// the signal as part of returning the RPC result to the update manager.
type gapAPI struct {
	*tg.Client
	backend *Backend
	stop    context.CancelCauseFunc
}

func (g gapAPI) mark(ctx context.Context, chats []int64, key, reason string) error {
	if len(chats) == 0 {
		return nil
	}
	err := g.backend.db.Gap(ctx, g.backend.account, chats, key, reason)
	if err != nil {
		g.stop(fmt.Errorf("record Telegram gap: %w", err))
	}
	return err
}

func (g gapAPI) UpdatesGetDifference(ctx context.Context, req *tg.UpdatesGetDifferenceRequest) (tg.UpdatesDifferenceClass, error) {
	reply, err := g.Client.UpdatesGetDifference(ctx, req)
	if gap, ok := reply.(*tg.UpdatesDifferenceTooLong); ok && err == nil {
		err = g.mark(ctx, g.backend.sourceIDs(), fmt.Sprintf("account:%d:%d", req.Pts, gap.Pts), "telegram_gap")
	}
	return reply, err
}

func (g gapAPI) UpdatesGetChannelDifference(ctx context.Context, req *tg.UpdatesGetChannelDifferenceRequest) (tg.UpdatesChannelDifferenceClass, error) {
	reply, err := g.Client.UpdatesGetChannelDifference(ctx, req)
	peer, ok := req.Channel.(*tg.InputChannel)
	if !ok {
		return reply, err
	}
	chat := int64(store.ChannelBase) - peer.ChannelID
	if !g.backend.hasSource(chat) {
		return reply, err
	}
	switch {
	case isUnavailable(err):
		if writeErr := g.mark(ctx, []int64{chat}, fmt.Sprintf("inaccessible:%d", req.Pts), "chat_unavailable"); writeErr != nil {
			return nil, writeErr
		}
	case err == nil:
		if gap, ok := reply.(*tg.UpdatesChannelDifferenceTooLong); ok {
			pts := 0
			if dialog, ok := gap.Dialog.(*tg.Dialog); ok {
				pts = dialog.Pts
			}
			err = g.mark(ctx, []int64{chat}, fmt.Sprintf("channel:%d:%d", req.Pts, pts), "telegram_gap")
		}
	}
	return reply, err
}

func decimal(n int64) string { return strconv.FormatInt(n, 10) }
