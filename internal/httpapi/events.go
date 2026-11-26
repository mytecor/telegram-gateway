package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/store"
)

func digest(parts ...any) string {
	data, _ := json.Marshal(parts)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func (s *server) sign(data string) []byte {
	mac := hmac.New(sha256.New, s.store.CursorKey)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func (s *server) cursor(kind, scope string, position int64) string {
	data := fmt.Sprintf("%s:%s:%s:%d", s.store.JournalID, kind, scope, position)
	return base64.RawURLEncoding.EncodeToString([]byte(data)) + "." + base64.RawURLEncoding.EncodeToString(s.sign(data))
}

func (s *server) position(w http.ResponseWriter, cursor, kind, scope string) (int64, bool) {
	if cursor == "" {
		return 0, true
	}
	encoded, signature, hasSignature := strings.Cut(cursor, ".")
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	sig, sigErr := base64.RawURLEncoding.DecodeString(signature)
	parts := strings.Split(string(data), ":")
	if err != nil || sigErr != nil || !hasSignature || len(parts) != 4 || parts[1] != kind {
		fail(w, 400, "invalid_cursor")
		return 0, false
	}
	if parts[0] != s.store.JournalID && kind == "events" {
		fail(w, 410, "resync_required")
		return 0, false
	}
	if parts[0] != s.store.JournalID || !hmac.Equal(sig, s.sign(string(data))) {
		fail(w, 400, "invalid_cursor")
		return 0, false
	}
	if parts[2] != scope {
		fail(w, 400, "cursor_scope_changed")
		return 0, false
	}
	pos, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || pos < 0 {
		fail(w, 400, "invalid_cursor")
		return 0, false
	}
	return pos, true
}

func (s *server) events(w http.ResponseWriter, r request) {
	var query client.EventQuery
	if !decode(w, r, &query) {
		return
	}
	limit, ok := pageLimit(query.Limit)
	if !ok || query.From != "" && (query.From != "latest" || query.Cursor != "") {
		fail(w, 400, "invalid_pagination")
		return
	}
	var filter store.PageFilter
	if query.Filter.ChatIDs == nil {
		chats, err := s.clientSubscribedChats(r.Context(), r.access)
		if err != nil {
			backendError(w, err)
			return
		}
		filter.Chats = chats
	} else {
		filter.Chats = make([]int64, 0, len(query.Filter.ChatIDs))
		for _, value := range query.Filter.ChatIDs {
			id, err := ChatID(value)
			if err != nil {
				fail(w, 400, "invalid_chat_id")
				return
			}
			if !r.access.allows(id) {
				fail(w, 403, "chat_forbidden")
				return
			}
			filter.Chats = append(filter.Chats, id)
		}
		slices.Sort(filter.Chats)
		filter.Chats = slices.Compact(filter.Chats)
	}
	if query.Filter.AccountIDs != nil {
		filter.Accounts = make([]int64, 0, len(query.Filter.AccountIDs))
		for _, value := range query.Filter.AccountIDs {
			id, err := strconv.ParseInt(value, 10, 64)
			if err != nil || id <= 0 || strconv.FormatInt(id, 10) != value {
				fail(w, 400, "invalid_account_id")
				return
			}
			filter.Accounts = append(filter.Accounts, id)
		}
		slices.Sort(filter.Accounts)
		filter.Accounts = slices.Compact(filter.Accounts)
	}
	if query.Filter.Types != nil {
		filter.Types = make([]string, 0, len(query.Filter.Types))
		for _, kind := range query.Filter.Types {
			switch kind {
			case client.Created, client.Edited, client.Deleted:
				filter.Types = append(filter.Types, string(kind))
			default:
				fail(w, 400, "invalid_event_type")
				return
			}
		}
		slices.Sort(filter.Types)
		filter.Types = slices.Compact(filter.Types)
	}
	scope := digest(r.access.name, filter)
	after, ok := s.position(w, query.Cursor, "events", scope)
	if !ok {
		return
	}
	if query.From == "latest" {
		high, err := s.store.HighWater(r.Context())
		if err != nil {
			backendError(w, err)
			return
		}
		response(w, 200, client.EventPage{Events: []client.Event{}, NextCursor: s.cursor("events", scope, high)})
		return
	}
	events, next, more, err := s.store.Page(r.Context(), after, limit, filter)
	if errors.Is(err, store.ErrCursorAhead) {
		fail(w, 410, "resync_required")
		return
	}
	if err != nil {
		backendError(w, err)
		return
	}
	response(w, 200, client.EventPage{Events: events, NextCursor: s.cursor("events", scope, next), HasMore: more})
}
