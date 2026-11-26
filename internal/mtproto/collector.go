package mtproto

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/mytecor/telegram-gateway/client"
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
	account int64
	sources map[int64]source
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
	b := &Backend{db: db, sources: make(map[int64]source)}
	dispatch := b.dispatcher()
	state := stateStorage{db.Pool}
	runID := decimal(time.Now().UnixNano())
	resync := func(chat int64, key, reason string) {
		chats := ids
		if chat != 0 {
			if _, ok := b.sources[chat]; !ok {
				return
			}
			chats = []int64{chat}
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

func (b *Backend) discover(ctx context.Context, ids []int64, storage stateStorage) error {
	for _, id := range ids {
		s := source{chat: client.Chat{ID: decimal(id), AccountID: decimal(b.account)}}
		if store.IsBasic(id) {
			s.peer = &tg.InputPeerChat{ChatID: -id}
		}
		b.sources[id] = s
	}
	iter := dialogs.NewQueryBuilder(b.api).GetDialogs().BatchSize(100).Iter()
	for iter.Next(ctx) {
		item := iter.Value()
		dialog, ok := item.Dialog.(*tg.Dialog)
		if !ok {
			continue
		}
		id := dialogID(dialog.Peer)
		s, selected := b.sources[id]
		if !selected {
			continue
		}
		s.peer = item.Peer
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
				return fmt.Errorf("no input peer for channel %s", s.chat.ID)
			}
			if err := storage.SetChannelAccessHash(ctx, b.account, peer.ChannelID, input.AccessHash); err != nil {
				return err
			}
			_, exists, err := storage.GetChannelPts(ctx, b.account, peer.ChannelID)
			if err != nil {
				return err
			}
			if !exists && dialog.Pts > 0 {
				if err := b.db.Gap(ctx, b.account, []int64{id}, fmt.Sprintf("initial_channel:%d", dialog.Pts), "channel_state_missing"); err != nil {
					return err
				}
				if err := storage.SetChannelPts(ctx, b.account, peer.ChannelID, dialog.Pts); err != nil {
					return err
				}
			}
		}
		b.sources[id] = s
	}
	return iter.Err()
}

func (b *Backend) Chats() []client.Chat {
	chats := make([]client.Chat, 0, len(b.sources))
	for _, id := range slices.Sorted(maps.Keys(b.sources)) {
		chats = append(chats, b.sources[id].chat)
	}
	return chats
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
			src, exists := b.sources[chat]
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
				if _, exists := b.sources[chat]; exists {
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
	err := g.backend.db.Gap(ctx, g.backend.account, chats, key, reason)
	if err != nil {
		g.stop(fmt.Errorf("record Telegram gap: %w", err))
	}
	return err
}

func (g gapAPI) UpdatesGetDifference(ctx context.Context, req *tg.UpdatesGetDifferenceRequest) (tg.UpdatesDifferenceClass, error) {
	reply, err := g.Client.UpdatesGetDifference(ctx, req)
	if gap, ok := reply.(*tg.UpdatesDifferenceTooLong); ok && err == nil {
		err = g.mark(ctx, slices.Sorted(maps.Keys(g.backend.sources)), fmt.Sprintf("account:%d:%d", req.Pts, gap.Pts), "telegram_gap")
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
	if _, tracked := g.backend.sources[chat]; !tracked {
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
