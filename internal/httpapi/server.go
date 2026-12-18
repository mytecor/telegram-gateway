package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/store"
)

var (
	ErrNoAuthor    = errors.New("no visible user author")
	ErrUnavailable = errors.New("chat unavailable")
	ErrNotFound    = errors.New("media not found")
	ErrInvalid     = errors.New("invalid Telegram request")
)

type Attachment interface {
	Metadata() client.Media
	Open(context.Context, int64, int64) (io.Reader, error)
}

type Telegram interface {
	ChatInfo(context.Context, int64) (client.ChatInfo, error)
	AuthorProfile(context.Context, int64, int) (client.AuthorProfile, error)
	CheckInvite(context.Context, int64, string) (bool, error)
	Chats(ctx context.Context, includeDialogs bool) ([]client.Chat, error)
	Subscribe(ctx context.Context, chatID int64) (client.Chat, error)
	Unsubscribe(chatID int64)
	History(ctx context.Context, chatID int64, topic, before, limit int) ([]client.Message, int, error)
	Search(ctx context.Context, chatID int64, q string, topic, before, limit int) ([]client.Message, int, error)
	Lookup(context.Context, int64, []int) ([]client.LookupResult, error)
	Media(context.Context, int64, int, string) (Attachment, error)
}

type Access struct {
	Name      string
	Token     string
	Chats     []int64
	AllowAll  bool
	DenyChats []int64
}

type credential struct {
	token     [32]byte
	name      string
	chats     []int64
	allowAll  bool
	denyChats []int64
}

func (c credential) allows(id int64) bool {
	if slices.Contains(c.denyChats, id) {
		return false
	}
	if c.allowAll {
		return true
	}
	return slices.Contains(c.chats, id)
}

type server struct {
	store    *store.Store
	telegram Telegram
	clients  []credential
}

func New(db *store.Store, telegram Telegram, clients []Access) http.Handler {
	s := &server{store: db, telegram: telegram}
	for _, c := range clients {
		chats := slices.Clone(c.Chats)
		slices.Sort(chats)
		deny := slices.Clone(c.DenyChats)
		slices.Sort(deny)
		s.clients = append(s.clients, credential{
			token:     sha256.Sum256([]byte(c.Token)),
			name:      c.Name,
			chats:     slices.Compact(chats),
			allowAll:  c.AllowAll,
			denyChats: slices.Compact(deny),
		})
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Pool.Ping(ctx); err != nil {
			fail(w, 503, "unavailable")
			return
		}
		response(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/chats", s.authorize(s.chats))
	mux.HandleFunc("GET /v1/chats/{chatId}/info", s.authorize(s.chatInfo))
	mux.HandleFunc("GET /v1/chats/{chatId}/messages/{messageId}/author", s.authorize(s.authorProfile))
	mux.HandleFunc("POST /v1/chats/{chatId}/invites/check", s.authorize(s.checkInvite))
	mux.HandleFunc("PUT /v1/subscriptions/{chatId}", s.authorize(s.subscribe))
	mux.HandleFunc("DELETE /v1/subscriptions/{chatId}", s.authorize(s.unsubscribe))
	mux.HandleFunc("GET /v1/chats/{chatId}/messages", s.authorize(s.history))
	mux.HandleFunc("GET /v1/chats/{chatId}/search", s.authorize(s.search))
	mux.HandleFunc("POST /v1/chats/{chatId}/messages/lookup", s.authorize(s.lookup))
	mux.HandleFunc("GET /v1/chats/{chatId}/messages/{messageId}/media/{mediaId}", s.authorize(s.media))
	mux.HandleFunc("POST /v1/events/query", s.authorize(s.events))
	return mux
}

type request struct {
	*http.Request
	access credential
	chatID int64
}

func (s *server) authorize(handle func(http.ResponseWriter, request)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		hash := sha256.Sum256([]byte(token))
		var access credential
		for _, c := range s.clients {
			if subtle.ConstantTimeCompare(c.token[:], hash[:]) == 1 {
				access = c
			}
		}
		if !strings.EqualFold(scheme, "Bearer") || token == "" || access.name == "" {
			w.Header().Set("WWW-Authenticate", "Bearer")
			fail(w, 401, "unauthorized")
			return
		}
		req := request{Request: r, access: access}
		if value := r.PathValue("chatId"); value != "" {
			id, err := ChatID(value)
			if err != nil {
				fail(w, 400, "invalid_chat_id")
				return
			}
			if !access.allows(id) {
				fail(w, 403, "chat_forbidden")
				return
			}
			req.chatID = id
		}
		timeout := time.Minute
		if r.PathValue("mediaId") != "" {
			timeout = 5 * time.Minute
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		handle(w, request{Request: req.WithContext(ctx), access: access, chatID: req.chatID})
	}
}

func ChatID(value string) (int64, error) {
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil || id >= 0 || id == store.ChannelBase || id < -1_997_852_516_352 || strconv.FormatInt(id, 10) != value {
		return 0, ErrInvalid
	}
	return id, nil
}

func positive(value string) (int, error) {
	id, err := strconv.ParseInt(value, 10, 32)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != value {
		return 0, ErrInvalid
	}
	return int(id), nil
}

func optionalID(value string) (int, error) {
	if value == "" {
		return 0, nil
	}
	return positive(value)
}

func pageLimit(limit int) (int, bool) {
	if limit == 0 {
		return 50, true
	}
	return limit, limit > 0 && limit <= 100
}

func params(r request) (topic, limit int, err error) {
	topic, err = optionalID(r.URL.Query().Get("topic_id"))
	if err != nil {
		return
	}
	limit, err = optionalID(r.URL.Query().Get("limit"))
	limit, ok := pageLimit(limit)
	if !ok || err != nil {
		err = ErrInvalid
	}
	return
}

func decode(w http.ResponseWriter, r request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil || dec.Decode(new(any)) != io.EOF {
		fail(w, 400, "invalid_json")
		return false
	}
	return true
}

func response(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, status int, code string) {
	response(w, status, map[string]string{"code": code})
}

func backendError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNoAuthor):
		fail(w, 404, "author_not_found")
	case errors.Is(err, ErrUnavailable):
		fail(w, 503, "chat_unavailable")
	case errors.Is(err, ErrNotFound):
		fail(w, 404, "media_not_found")
	case errors.Is(err, ErrInvalid):
		fail(w, 400, "invalid_request")
	case errors.Is(err, context.DeadlineExceeded):
		fail(w, 504, "timeout")
	default:
		slog.Error("request failed", "error", err)
		fail(w, 502, "upstream_error")
	}
}

func (s *server) clientSubscribedChats(ctx context.Context, access credential) ([]int64, error) {
	chats := slices.Clone(access.chats)
	if s.store != nil {
		dynamic, err := s.store.ClientSubscriptions(ctx, access.name)
		if err != nil {
			return nil, err
		}
		chats = append(chats, dynamic...)
	}
	chats = slices.DeleteFunc(chats, func(id int64) bool { return !access.allows(id) })
	slices.Sort(chats)
	return slices.Compact(chats), nil
}

func (s *server) isStaticChat(id int64) bool {
	for _, c := range s.clients {
		if slices.Contains(c.chats, id) {
			return true
		}
	}
	return false
}

func (s *server) chats(w http.ResponseWriter, r request) {
	includeDialogs := r.access.allowAll || r.URL.Query().Get("all") == "true"
	raw, err := s.telegram.Chats(r.Context(), includeDialogs)
	if err != nil {
		backendError(w, err)
		return
	}
	subscribed, err := s.clientSubscribedChats(r.Context(), r.access)
	if err != nil {
		backendError(w, err)
		return
	}
	result := []client.Chat{}
	for _, chat := range raw {
		id, err := ChatID(chat.ID)
		if err != nil || !r.access.allows(id) {
			continue
		}
		chat.Subscribed = slices.Contains(subscribed, id)
		result = append(result, chat)
	}
	response(w, 200, struct {
		Chats []client.Chat `json:"chats"`
	}{result})
}

func (s *server) subscribe(w http.ResponseWriter, r request) {
	chat, err := s.telegram.Subscribe(r.Context(), r.chatID)
	if err != nil {
		backendError(w, err)
		return
	}
	if s.store != nil {
		accountID, _ := strconv.ParseInt(chat.AccountID, 10, 64)
		if err := s.store.SubscribeClient(r.Context(), r.access.name, accountID, r.chatID, strconv.FormatInt(time.Now().UnixNano(), 10)); err != nil {
			backendError(w, err)
			return
		}
	}
	chat.Subscribed = true
	response(w, 200, chat)
}

func (s *server) unsubscribe(w http.ResponseWriter, r request) {
	if s.store != nil {
		deactivated, err := s.store.UnsubscribeClient(r.Context(), r.access.name, r.chatID, s.isStaticChat(r.chatID))
		if err != nil {
			backendError(w, err)
			return
		}
		if deactivated {
			s.telegram.Unsubscribe(r.chatID)
		}
	}
	response(w, 200, map[string]any{
		"chat_id":    strconv.FormatInt(r.chatID, 10),
		"subscribed": false,
	})
}

func (s *server) history(w http.ResponseWriter, r request) {
	topic, limit, err := params(r)
	before, idErr := optionalID(r.URL.Query().Get("before_id"))
	if err != nil || idErr != nil {
		fail(w, 400, "invalid_pagination")
		return
	}
	messages, next, err := s.telegram.History(r.Context(), r.chatID, topic, before, limit)
	if err != nil {
		backendError(w, err)
		return
	}
	result := client.HistoryPage{Messages: messages}
	if next > 0 {
		result.NextBeforeID = strconv.Itoa(next)
	}
	response(w, 200, result)
}

func (s *server) search(w http.ResponseWriter, r request) {
	topic, limit, err := params(r)
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if err != nil || q == "" || len(q) > 1024 {
		fail(w, 400, "invalid_search")
		return
	}
	scope := digest(r.access.name, r.chatID, q, topic)
	before, ok := s.position(w, r.URL.Query().Get("cursor"), "search", scope)
	if !ok {
		return
	}
	messages, next, err := s.telegram.Search(r.Context(), r.chatID, q, topic, int(before), limit)
	if err != nil {
		backendError(w, err)
		return
	}
	result := client.SearchPage{Messages: messages}
	if next > 0 {
		result.NextCursor = s.cursor("search", scope, int64(next))
	}
	response(w, 200, result)
}

func (s *server) lookup(w http.ResponseWriter, r request) {
	var body struct {
		IDs []string `json:"message_ids"`
	}
	if !decode(w, r, &body) {
		return
	}
	if len(body.IDs) == 0 || len(body.IDs) > 100 {
		fail(w, 400, "invalid_message_ids")
		return
	}
	ids := make([]int, len(body.IDs))
	for i, id := range body.IDs {
		value, err := positive(id)
		if err != nil {
			fail(w, 400, "invalid_message_id")
			return
		}
		ids[i] = value
	}
	results, err := s.telegram.Lookup(r.Context(), r.chatID, ids)
	if err != nil {
		backendError(w, err)
		return
	}
	response(w, 200, struct {
		Results []client.LookupResult `json:"results"`
	}{results})
}

func (s *server) media(w http.ResponseWriter, r request) {
	id, err := positive(r.PathValue("messageId"))
	if err != nil {
		fail(w, 400, "invalid_message_id")
		return
	}
	file, err := s.telegram.Media(r.Context(), r.chatID, id, r.PathValue("mediaId"))
	if err != nil {
		backendError(w, err)
		return
	}
	meta := file.Metadata()
	if meta.Size <= 0 {
		fail(w, 404, "media_not_found")
		return
	}
	if meta.Kind == "video" {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	start, length, part := int64(0), meta.Size, false
	if value := r.Header.Get("Range"); value != "" && meta.Kind == "video" {
		start, length, part = byteRange(value, meta.Size)
		if !part {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
			fail(w, 416, "range_not_satisfiable")
			return
		}
	}
	maxChunk := int64(20 << 20)
	if meta.Kind == "video" {
		maxChunk = 100 << 20
	}
	if r.Method != http.MethodHead && length > maxChunk {
		fail(w, 413, "media_size_limit")
		return
	}
	var reader io.Reader
	if r.Method != http.MethodHead {
		reader, err = file.Open(r.Context(), start, length)
		if err != nil {
			backendError(w, err)
			return
		}
	}
	w.Header().Set("Content-Type", meta.MIMEType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	status := http.StatusOK
	if part {
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, meta.Size))
	}
	controller := http.NewResponseController(w)
	_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Minute))
	w.WriteHeader(status)
	if reader != nil {
		if _, err := io.CopyN(w, reader, length); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

func byteRange(value string, size int64) (start, length int64, ok bool) {
	bytes, ok := strings.CutPrefix(value, "bytes=")
	first, last, split := strings.Cut(bytes, "-")
	if !ok || !split || strings.Contains(last, ",") {
		return 0, 0, false
	}
	parse := func(s string) (int64, error) {
		n, err := strconv.ParseUint(s, 10, 63)
		return int64(n), err
	}
	if first == "" {
		n, err := parse(last)
		n = min(n, size)
		return size - n, n, err == nil && n > 0
	}
	start, err := parse(first)
	if err != nil || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if last != "" {
		lastByte, err := parse(last)
		if err != nil || lastByte < start {
			return 0, 0, false
		}
		end = min(end, lastByte)
	}
	return start, end - start + 1, true
}

func (s *server) chatInfo(w http.ResponseWriter, r request) {
	info, err := s.telegram.ChatInfo(r.Context(), r.chatID)
	if err != nil {
		backendError(w, err)
		return
	}
	response(w, http.StatusOK, info)
}

func (s *server) authorProfile(w http.ResponseWriter, r request) {
	id, err := positive(r.PathValue("messageId"))
	if err != nil {
		fail(w, 400, "invalid_message_id")
		return
	}
	profile, err := s.telegram.AuthorProfile(r.Context(), r.chatID, id)
	if err != nil {
		backendError(w, err)
		return
	}
	response(w, http.StatusOK, profile)
}

var inviteHash = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func (s *server) checkInvite(w http.ResponseWriter, r request) {
	var body struct {
		Hash string `json:"hash"`
	}
	if !decode(w, r, &body) {
		return
	}
	if !inviteHash.MatchString(body.Hash) {
		fail(w, 400, "invalid_invite_hash")
		return
	}
	matches, err := s.telegram.CheckInvite(r.Context(), r.chatID, body.Hash)
	if err != nil {
		backendError(w, err)
		return
	}
	response(w, http.StatusOK, client.InviteCheck{Matches: matches})
}
