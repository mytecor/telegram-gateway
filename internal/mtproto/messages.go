package mtproto

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/httpapi"
	"github.com/mytecor/telegram-gateway/internal/store"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func wait(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func dialogID(peer tg.PeerClass) int64 {
	switch p := peer.(type) {
	case *tg.PeerChat:
		return -p.ChatID
	case *tg.PeerChannel:
		return store.ChannelBase - p.ChannelID
	case *tg.PeerUser:
		return p.UserID
	default:
		return 0
	}
}

func normalize(m *tg.Message, forum bool) client.Message {
	msg := client.Message{ChatID: decimal(dialogID(m.PeerID)), ID: strconv.Itoa(m.ID), Text: m.Message,
		PublishedAt: time.Unix(int64(m.Date), 0).UTC(), AuthorName: m.PostAuthor}
	if author := dialogID(m.FromID); author != 0 {
		msg.AuthorID = decimal(author)
	} else if m.Post {
		msg.AuthorID = msg.ChatID
	}
	if m.EditDate > 0 {
		edited := time.Unix(int64(m.EditDate), 0).UTC()
		msg.EditedAt = &edited
	}
	if m.GroupedID != 0 {
		msg.AlbumID = decimal(m.GroupedID)
	}
	if forum {
		msg.TopicID = "1"
	}
	if reply, ok := m.ReplyTo.(*tg.MessageReplyHeader); ok {
		if reply.ReplyToMsgID > 0 {
			msg.ReplyToID = strconv.Itoa(reply.ReplyToMsgID)
		}
		if peer := dialogID(reply.ReplyToPeerID); peer != 0 {
			msg.ReplyToChatID = decimal(peer)
		}
		if reply.ForumTopic {
			topic := reply.ReplyToTopID
			if topic == 0 {
				topic = reply.ReplyToMsgID
			}
			if topic > 0 {
				msg.TopicID = strconv.Itoa(topic)
			}
		}
	}
	for _, raw := range m.Entities {
		v, ok := raw.(interface {
			GetOffset() int
			GetLength() int
		})
		if !ok {
			continue
		}
		entity := client.Entity{
			Type:   strings.TrimPrefix(raw.TypeName(), "messageEntity"),
			Offset: v.GetOffset(), Length: v.GetLength(),
		}
		switch e := raw.(type) {
		case *tg.MessageEntityTextURL:
			entity.URL = e.URL
		case *tg.MessageEntityPre:
			entity.Language = e.Language
		case *tg.MessageEntityMentionName:
			entity.UserID = decimal(e.UserID)
		case *tg.MessageEntityCustomEmoji:
			entity.DocumentID = decimal(e.DocumentID)
		}
		msg.Entities = append(msg.Entities, entity)
	}
	if file, ok := attachment(m); ok {
		msg.Media = []client.Media{file.meta}
	}
	return msg
}

func isUnavailable(err error) bool {
	return tgerr.Is(err, "CHANNEL_PRIVATE", "CHANNEL_INVALID", "CHAT_ID_INVALID", "CHAT_FORBIDDEN", "USER_BANNED_IN_CHANNEL", "PEER_ID_INVALID")
}

func telegramError(err error) error {
	switch {
	case isUnavailable(err):
		return httpapi.ErrUnavailable
	case tgerr.Is(err, "TOPIC_ID_INVALID", "MSG_ID_INVALID", "MESSAGE_ID_INVALID", "SEARCH_QUERY_EMPTY"):
		return httpapi.ErrInvalid
	default:
		return err
	}
}

func (b *Backend) peer(chat int64) (source, error) {
	s, _ := b.getSource(chat)
	if s.peer == nil {
		return s, httpapi.ErrUnavailable
	}
	return s, nil
}

func (b *Backend) History(ctx context.Context, chat int64, topic, before, limit int) ([]client.Message, int, error) {
	src, err := b.peer(chat)
	if err != nil {
		return nil, 0, err
	}
	var page tg.MessagesMessagesClass
	if topic > 1 {
		page, err = b.api.MessagesGetReplies(ctx, &tg.MessagesGetRepliesRequest{Peer: src.peer, MsgID: topic, OffsetID: before, Limit: limit})
	} else {
		page, err = b.api.MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{Peer: src.peer, OffsetID: before, Limit: limit})
	}
	if err != nil {
		return nil, 0, telegramError(err)
	}
	return b.page(ctx, chat, topic, before, page)
}

func (b *Backend) Search(ctx context.Context, chat int64, q string, topic, before, limit int) ([]client.Message, int, error) {
	src, err := b.peer(chat)
	if err != nil {
		return nil, 0, err
	}
	req := &tg.MessagesSearchRequest{Peer: src.peer, Q: q, OffsetID: before, Limit: limit, Filter: &tg.InputMessagesFilterEmpty{}}
	if topic > 1 {
		req.SetTopMsgID(topic)
	}
	page, err := b.api.MessagesSearch(ctx, req)
	if err != nil {
		return nil, 0, telegramError(err)
	}
	return b.page(ctx, chat, topic, before, page)
}

func (b *Backend) page(ctx context.Context, chat int64, topic, before int, response tg.MessagesMessagesClass) ([]client.Message, int, error) {
	reply, ok := response.AsModified()
	if !ok {
		return nil, 0, fmt.Errorf("unexpected Telegram result")
	}
	raw := reply.GetMessages()
	next := 0
	idSet := make([]int, 0, len(raw))
	messages := make([]client.Message, 0, len(raw))
	for _, item := range raw {
		id := item.GetID()
		if id <= 0 || before != 0 && id >= before {
			continue
		}
		if next == 0 || id < next {
			next = id
		}
		m, ok := item.(*tg.Message)
		if !ok || dialogID(m.PeerID) != chat {
			continue
		}
		src, _ := b.getSource(chat)
		msg := normalize(m, src.forum)
		if topic != 0 && msg.TopicID != strconv.Itoa(topic) {
			continue
		}
		idSet, messages = append(idSet, id), append(messages, msg)
	}
	deleted, err := b.db.Observe(ctx, b.account, chat, idSet)
	if err != nil {
		return nil, 0, err
	}
	messages = slices.DeleteFunc(messages, func(m client.Message) bool {
		id, _ := strconv.Atoi(m.ID)
		return deleted[id]
	})
	// Telegram may return a short page despite older messages being available.
	// Continue until an empty or non-advancing page, even if filtering hid all entries.
	return messages, next, nil
}

func (b *Backend) byID(ctx context.Context, chat int64, ids []int) (map[int]*tg.Message, error) {
	found, _, err := b.lookupMessages(ctx, chat, ids)
	return found, err
}

func (b *Backend) lookupMessages(ctx context.Context, chat int64, ids []int) (map[int]*tg.Message, []tg.UserClass, error) {
	s, err := b.peer(chat)
	if err != nil {
		return nil, nil, err
	}
	input := make([]tg.InputMessageClass, 0, len(ids))
	for _, id := range ids {
		input = append(input, &tg.InputMessageID{ID: id})
	}
	var result tg.MessagesMessagesClass
	switch peer := s.peer.(type) {
	case *tg.InputPeerChat:
		// The account-wide ID lookup itself cannot establish group access.
		full, err := b.api.MessagesGetFullChat(ctx, peer.ChatID)
		if err != nil {
			return nil, nil, telegramError(err)
		}
		member := false
		for _, entity := range full.Chats {
			if c, ok := entity.(*tg.Chat); ok && c.ID == peer.ChatID && !c.Left && !c.Deactivated {
				member = true
			}
		}
		if !member {
			return nil, nil, httpapi.ErrUnavailable
		}
		result, err = b.api.MessagesGetMessages(ctx, input)
		if err != nil {
			return nil, nil, telegramError(err)
		}
	case *tg.InputPeerChannel:
		result, err = b.api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
			Channel: &tg.InputChannel{ChannelID: peer.ChannelID, AccessHash: peer.AccessHash}, ID: input,
		})
		if err != nil {
			return nil, nil, telegramError(err)
		}
	default:
		return nil, nil, httpapi.ErrUnavailable
	}
	page, ok := result.AsModified()
	if !ok {
		return nil, nil, fmt.Errorf("unexpected Telegram lookup result")
	}
	found := map[int]*tg.Message{}
	observed := make([]int, 0, len(ids))
	for _, raw := range page.GetMessages() {
		m, ok := raw.(*tg.Message)
		if ok && dialogID(m.PeerID) == chat && slices.Contains(ids, m.ID) {
			found[m.ID] = m
			observed = append(observed, m.ID)
		}
	}
	deleted, err := b.db.Observe(ctx, b.account, chat, observed)
	if err != nil {
		return nil, nil, err
	}
	for id := range deleted {
		delete(found, id)
	}
	return found, page.GetUsers(), nil
}

func (b *Backend) Lookup(ctx context.Context, chat int64, ids []int) ([]client.LookupResult, error) {
	found, err := b.byID(ctx, chat, ids)
	if err != nil {
		return nil, err
	}
	results := make([]client.LookupResult, 0, len(ids))
	src, _ := b.getSource(chat)
	for _, id := range ids {
		item := client.LookupResult{ID: strconv.Itoa(id), Status: "missing"}
		if m := found[id]; m != nil {
			message := normalize(m, src.forum)
			item.Status, item.Message = "found", &message
		}
		results = append(results, item)
	}
	return results, nil
}
