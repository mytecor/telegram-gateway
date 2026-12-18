package mtproto

import (
	"context"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/httpapi"
	"github.com/mytecor/telegram-gateway/internal/store"
)

// memberID only accepts live groups and channels the account belongs to.
func memberID(chat tg.ChatClass) int64 {
	switch c := chat.(type) {
	case *tg.Chat:
		if !c.Left && !c.Deactivated {
			return -c.ID
		}
	case *tg.Channel:
		if !c.Left {
			return store.ChannelBase - c.ID
		}
	}
	return 0
}

func (b *Backend) ChatInfo(ctx context.Context, chat int64) (client.ChatInfo, error) {
	var info client.ChatInfo
	src, err := b.peer(chat)
	if err != nil {
		return info, err
	}
	var full *tg.MessagesChatFull
	switch p := src.peer.(type) {
	case *tg.InputPeerChat:
		full, err = b.api.MessagesGetFullChat(ctx, p.ChatID)
	case *tg.InputPeerChannel:
		full, err = b.api.ChannelsGetFullChannel(ctx, &tg.InputChannel{ChannelID: p.ChannelID, AccessHash: p.AccessHash})
	default:
		return info, httpapi.ErrUnavailable
	}
	if err != nil {
		return info, telegramError(err)
	}
	for _, entity := range full.Chats {
		if memberID(entity) != chat || full.FullChat.GetID() != entity.GetID() {
			continue
		}
		info.ChatID = decimal(chat)
		info.About = full.FullChat.GetAbout()
		if ch, ok := entity.(*tg.Channel); ok {
			info.Username = ch.Username
		}
		return info, nil
	}
	return info, httpapi.ErrUnavailable
}

func (b *Backend) AuthorProfile(ctx context.Context, chat int64, message int) (client.AuthorProfile, error) {
	var profile client.AuthorProfile
	// Reuse lookup's membership, peer and deletion checks. Never accept an arbitrary user ID.
	found, users, err := b.lookupMessages(ctx, chat, []int{message})
	if err != nil {
		return profile, err
	}
	m := found[message]
	if m == nil {
		return profile, httpapi.ErrNoAuthor
	}
	user, ok := m.FromID.(*tg.PeerUser)
	if !ok {
		return profile, httpapi.ErrNoAuthor
	}
	src, err := b.peer(chat)
	if err != nil {
		return profile, err
	}
	// Minimal user entities only have a message-scoped reference.
	var ref tg.InputUserClass = &tg.InputUserFromMessage{Peer: src.peer, MsgID: message, UserID: user.UserID}
	for _, entity := range users {
		if u, ok := entity.(*tg.User); ok && u.ID == user.UserID && !u.Min && u.AccessHash != 0 {
			ref = &tg.InputUser{UserID: u.ID, AccessHash: u.AccessHash}
			break
		}
	}
	full, err := b.api.UsersGetFullUser(ctx, ref)
	if tgerr.Is(err, "USER_ID_INVALID", "USER_DEACTIVATED", "INPUT_USER_DEACTIVATED") {
		return profile, httpapi.ErrNoAuthor
	}
	if err != nil {
		return profile, telegramError(err)
	}
	if full.FullUser.ID != user.UserID {
		return profile, httpapi.ErrNoAuthor
	}
	for _, entity := range full.Users {
		if u, ok := entity.(*tg.User); ok && u.ID == user.UserID && !u.Deleted {
			return client.AuthorProfile{AuthorID: decimal(user.UserID), Username: u.Username, About: full.FullUser.About}, nil
		}
	}
	return profile, httpapi.ErrNoAuthor
}

func (b *Backend) CheckInvite(ctx context.Context, chat int64, hash string) (bool, error) {
	if _, err := b.peer(chat); err != nil {
		return false, err
	}
	result, err := b.api.MessagesCheckChatInvite(ctx, hash)
	if tgerr.Is(err, "INVITE_HASH_INVALID", "INVITE_HASH_EMPTY", "INVITE_HASH_EXPIRED") {
		return false, nil
	}
	if err != nil {
		return false, telegramError(err)
	}
	// Never expose the target of an unrelated invitation.
	joined, ok := result.(*tg.ChatInviteAlready)
	return ok && memberID(joined.Chat) == chat, nil
}
