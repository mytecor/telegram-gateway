package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type Client struct {
	base, token string
	http        *http.Client
}

func New(baseURL, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("invalid service URL")
	}
	if httpClient == nil {
		copyClient := *http.DefaultClient
		// Do not send a service credential to a redirected origin.
		copyClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		httpClient = &copyClient
	}
	return &Client{base: strings.TrimRight(u.String(), "/"), token: token, http: httpClient}, nil
}

type Error struct {
	Status int
	Code   string
}

func (e *Error) Error() string {
	return fmt.Sprintf("telegram-gateway HTTP %d (%s)", e.Status, e.Code)
}

func (c *Client) request(ctx context.Context, method, path string, body any, byteRange string) (*http.Response, error) {
	var input io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		input = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, input)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		var result struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&result)
		return nil, &Error{Status: resp.StatusCode, Code: result.Code}
	}
	return resp, nil
}

func (c *Client) json(ctx context.Context, method, path string, in, out any) error {
	resp, err := c.request(ctx, method, path, in, "")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) Chats(ctx context.Context) ([]Chat, error) {
	var out struct {
		Chats []Chat `json:"chats"`
	}
	err := c.json(ctx, http.MethodGet, "/v1/chats", nil, &out)
	return out.Chats, err
}

func (c *Client) Subscribe(ctx context.Context, chat string) (Chat, error) {
	var out Chat
	err := c.json(ctx, http.MethodPut, "/v1/subscriptions/"+url.PathEscape(chat), nil, &out)
	return out, err
}

func (c *Client) Unsubscribe(ctx context.Context, chat string) error {
	var out struct {
		ChatID     string `json:"chat_id"`
		Subscribed bool   `json:"subscribed"`
	}
	return c.json(ctx, http.MethodDelete, "/v1/subscriptions/"+url.PathEscape(chat), nil, &out)
}

func (c *Client) Events(ctx context.Context, query EventQuery) (EventPage, error) {
	var page EventPage
	err := c.json(ctx, http.MethodPost, "/v1/events/query", query, &page)
	return page, err
}

func chatPath(chat string) string {
	return "/v1/chats/" + url.PathEscape(chat)
}

func pageParams(topic string, limit int) url.Values {
	q := make(url.Values)
	if topic != "" {
		q.Set("topic_id", topic)
	}
	if limit != 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	return q
}

func (c *Client) History(ctx context.Context, chat, topic, before string, limit int) (HistoryPage, error) {
	params := pageParams(topic, limit)
	if before != "" {
		params.Set("before_id", before)
	}
	var page HistoryPage
	err := c.json(ctx, http.MethodGet, chatPath(chat)+"/messages?"+params.Encode(), nil, &page)
	return page, err
}

func (c *Client) Search(ctx context.Context, chat, text, topic, cursor string, limit int) (SearchPage, error) {
	params := pageParams(topic, limit)
	params.Set("q", text)
	if cursor != "" {
		params.Set("cursor", cursor)
	}
	var page SearchPage
	err := c.json(ctx, http.MethodGet, chatPath(chat)+"/search?"+params.Encode(), nil, &page)
	return page, err
}

func (c *Client) Lookup(ctx context.Context, chat string, ids []string) ([]LookupResult, error) {
	body := struct {
		IDs []string `json:"message_ids"`
	}{ids}
	var out struct {
		Results []LookupResult `json:"results"`
	}
	err := c.json(ctx, http.MethodPost, chatPath(chat)+"/messages/lookup", body, &out)
	return out.Results, err
}

// Media returns the streaming response. The caller closes its body.
func (c *Client) Media(ctx context.Context, chat, message, media, byteRange string) (*http.Response, error) {
	path := chatPath(chat) + "/messages/" + url.PathEscape(message) + "/media/" + url.PathEscape(media)
	return c.request(ctx, http.MethodGet, path, nil, byteRange)
}

func (c *Client) ChatInfo(ctx context.Context, chat string) (ChatInfo, error) {
	var out ChatInfo
	err := c.json(ctx, http.MethodGet, chatPath(chat)+"/info", nil, &out)
	return out, err
}

func (c *Client) AuthorProfile(ctx context.Context, chat, message string) (AuthorProfile, error) {
	var out AuthorProfile
	err := c.json(ctx, http.MethodGet, chatPath(chat)+"/messages/"+url.PathEscape(message)+"/author", nil, &out)
	return out, err
}

// CheckInvite compares an invite hash with a known chat without joining it.
func (c *Client) CheckInvite(ctx context.Context, chat, hash string) (bool, error) {
	var out InviteCheck
	err := c.json(ctx, http.MethodPost, chatPath(chat)+"/invites/check", map[string]string{"hash": hash}, &out)
	return out.Matches, err
}
