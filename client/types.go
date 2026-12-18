package client

import "time"

type Chat struct {
	ID         string `json:"chat_id"`
	AccountID  string `json:"account_id"`
	Title      string `json:"title,omitempty"`
	Subscribed bool   `json:"subscribed,omitempty"`
}

type Entity struct {
	Type       string `json:"type"`
	Offset     int    `json:"offset"`
	Length     int    `json:"length"`
	URL        string `json:"url,omitempty"`
	Language   string `json:"language,omitempty"`
	UserID     string `json:"user_id,omitempty"`
	DocumentID string `json:"document_id,omitempty"`
}

type Media struct {
	ID       string  `json:"media_id"`
	Kind     string  `json:"kind"`
	Size     int64   `json:"size"`
	MIMEType string  `json:"mime_type"`
	Width    int     `json:"width,omitempty"`
	Height   int     `json:"height,omitempty"`
	Duration float64 `json:"duration,omitempty"`
}

type Message struct {
	ChatID        string     `json:"chat_id"`
	ID            string     `json:"message_id"`
	AuthorID      string     `json:"author_id,omitempty"`
	AuthorName    string     `json:"author_name,omitempty"`
	Text          string     `json:"text"`
	Entities      []Entity   `json:"entities,omitempty"`
	TopicID       string     `json:"topic_id,omitempty"`
	AlbumID       string     `json:"album_id,omitempty"`
	ReplyToID     string     `json:"reply_to_message_id,omitempty"`
	ReplyToChatID string     `json:"reply_to_chat_id,omitempty"`
	PublishedAt   time.Time  `json:"published_at"`
	EditedAt      *time.Time `json:"edited_at,omitempty"`
	Media         []Media    `json:"media,omitempty"`
}

type EventType string

const (
	Created EventType = "message.created"
	Edited  EventType = "message.edited"
	Deleted EventType = "message.deleted"
	Resync  EventType = "resync_required"
)

type Event struct {
	ID        string    `json:"event_id"`
	Type      EventType `json:"type"`
	AccountID string    `json:"account_id"`
	ChatID    string    `json:"chat_id"`
	MessageID string    `json:"message_id,omitempty"`
	Message   *Message  `json:"message,omitempty"`
	Reason    string    `json:"reason,omitempty"`
}

type Filter struct {
	ChatIDs    []string    `json:"chat_ids"`
	AccountIDs []string    `json:"account_ids"`
	Types      []EventType `json:"types"`
}

type EventQuery struct {
	Filter Filter `json:"filter"`
	Cursor string `json:"cursor,omitempty"`
	From   string `json:"from,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

type EventPage struct {
	Events     []Event `json:"events"`
	NextCursor string  `json:"next_cursor"`
	HasMore    bool    `json:"has_more"`
}

type HistoryPage struct {
	Messages     []Message `json:"messages"`
	NextBeforeID string    `json:"next_before_id,omitempty"`
}

type SearchPage struct {
	Messages   []Message `json:"messages"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

type LookupResult struct {
	ID      string   `json:"message_id"`
	Status  string   `json:"status"`
	Message *Message `json:"message,omitempty"`
}

type ChatInfo struct {
	ChatID   string `json:"chat_id"`
	Username string `json:"username,omitempty"`
	About    string `json:"about"`
}

type AuthorProfile struct {
	AuthorID string `json:"author_id"`
	Username string `json:"username,omitempty"`
	About    string `json:"about"`
}

type InviteCheck struct {
	Matches bool `json:"matches"`
}
