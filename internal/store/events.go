package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/mytecor/telegram-gateway/client"

	"github.com/jackc/pgx/v5"
)

func appendEvent(ctx context.Context, tx pgx.Tx, accountID, chatID int64, messageID int, kind client.EventType, key string, payload []byte, reason string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO events(account_id,chat_id,message_id,type,dedup_key,payload,reason)
		VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(account_id,chat_id,dedup_key) DO NOTHING`,
		accountID, chatID, messageID, kind, key, payload, reason)
	return err
}

type Writer struct {
	ctx context.Context
	tx  pgx.Tx
}

func (s *Store) Apply(ctx context.Context, apply func(*Writer) error) error {
	return s.write(ctx, func(tx pgx.Tx) error { return apply(&Writer{ctx: ctx, tx: tx}) })
}

func (w *Writer) Publish(accountID, chatID int64, messageID, pts int, kind client.EventType, message client.Message) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s:%d", kind, messageID)
	if kind == client.Edited {
		if pts > 0 {
			key += ":" + strconv.Itoa(pts)
		} else {
			key += fmt.Sprintf(":%x", sha256.Sum256(payload))
		}
	}
	if IsBasic(chatID) {
		deleted, err := observeBasic(w.ctx, w.tx, accountID, chatID, messageID)
		if err != nil || deleted {
			return err
		}
	} else {
		var deleted bool
		err := w.tx.QueryRow(w.ctx, "SELECT EXISTS(SELECT 1 FROM events WHERE account_id=$1 AND chat_id=$2 AND dedup_key=$3)",
			accountID, chatID, "delete:"+strconv.Itoa(messageID)).Scan(&deleted)
		if err != nil || deleted {
			return err
		}
	}
	return appendEvent(w.ctx, w.tx, accountID, chatID, messageID, kind, key, payload, "")
}

const ChannelBase = -1_000_000_000_000

func IsBasic(chatID int64) bool { return chatID < 0 && chatID > ChannelBase }

func observeBasic(ctx context.Context, tx pgx.Tx, accountID, chatID int64, id int) (bool, error) {
	var deleted bool
	err := tx.QueryRow(ctx, `
		INSERT INTO basic_messages(account_id,message_id,chat_id) VALUES($1,$2,$3)
		ON CONFLICT(account_id,message_id) DO UPDATE SET chat_id=EXCLUDED.chat_id
		WHERE basic_messages.chat_id IS NULL OR basic_messages.chat_id=EXCLUDED.chat_id
		RETURNING deleted`, accountID, id, chatID).Scan(&deleted)
	if err != nil || !deleted {
		return deleted, err
	}
	return true, appendDelete(ctx, tx, accountID, chatID, id)
}

func appendDelete(ctx context.Context, tx pgx.Tx, accountID, chatID int64, id int) error {
	return appendEvent(ctx, tx, accountID, chatID, id, client.Deleted, "delete:"+strconv.Itoa(id), nil, "")
}

// Observe records IDs before exposing history/lookup/search to consumers.
func (s *Store) Observe(ctx context.Context, accountID, chatID int64, ids []int) (map[int]bool, error) {
	deleted := make(map[int]bool)
	if len(ids) == 0 {
		return deleted, nil
	}
	if !IsBasic(chatID) {
		rows, err := s.Pool.Query(ctx, "SELECT message_id FROM events WHERE account_id=$1 AND chat_id=$2 AND type='message.deleted' AND message_id=ANY($3::integer[])", accountID, chatID, ids)
		if err != nil {
			return nil, err
		}
		tombstones, err := pgx.CollectRows(rows, pgx.RowTo[int])
		for _, id := range tombstones {
			deleted[id] = true
		}
		return deleted, err
	}
	err := s.write(ctx, func(tx pgx.Tx) error {
		for _, id := range ids {
			gone, err := observeBasic(ctx, tx, accountID, chatID, id)
			if err != nil {
				return err
			}
			if gone {
				deleted[id] = true
			}
		}
		return nil
	})
	return deleted, err
}

func (w *Writer) Delete(accountID, chatID int64, ids []int) error {
	for _, id := range ids {
		target := chatID
		if target == 0 {
			var known *int64
			err := w.tx.QueryRow(w.ctx, `
					INSERT INTO basic_messages(account_id,message_id,deleted) VALUES($1,$2,true)
					ON CONFLICT(account_id,message_id) DO UPDATE SET deleted=true RETURNING chat_id`,
				accountID, id).Scan(&known)
			if err != nil {
				return err
			}
			if known == nil {
				continue
			}
			target = *known
		}
		if err := appendDelete(w.ctx, w.tx, accountID, target, id); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Gap(ctx context.Context, accountID int64, chats []int64, key, reason string) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		for _, chatID := range chats {
			if err := appendEvent(ctx, tx, accountID, chatID, 0, client.Resync, "gap:"+key, nil, reason); err != nil {
				return err
			}
		}
		return nil
	})
}

type PageFilter struct {
	Chats    []int64
	Accounts []int64
	Types    []string
}

func (s *Store) HighWater(ctx context.Context) (id int64, err error) {
	err = s.Pool.QueryRow(ctx, "SELECT coalesce(max(id),0) FROM events").Scan(&id)
	return
}

func (s *Store) Page(ctx context.Context, after int64, limit int, f PageFilter) ([]client.Event, int64, bool, error) {
	high, err := s.HighWater(ctx)
	if err != nil {
		return nil, 0, false, err
	}
	if after > high {
		return nil, 0, false, ErrCursorAhead
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT id,account_id,chat_id,message_id,type,payload,reason FROM events
		WHERE id>$1 AND id<=$2 AND chat_id=ANY($3)
		AND (type='resync_required' OR
		    (($4::bigint[] IS NULL OR account_id=ANY($4)) AND ($5::text[] IS NULL OR type=ANY($5))))
		ORDER BY id LIMIT $6`, after, high, f.Chats, f.Accounts, f.Types, limit+1)
	if err != nil {
		return nil, 0, false, err
	}
	defer rows.Close()
	events := make([]client.Event, 0, limit)
	var last int64
	for rows.Next() {
		var event client.Event
		var id, accountID, chatID int64
		var messageID int
		if err := rows.Scan(&id, &accountID, &chatID, &messageID, &event.Type, &event.Message, &event.Reason); err != nil {
			return nil, 0, false, err
		}
		if len(events) == limit {
			return events, last, true, nil
		}
		event.ID = strconv.FormatInt(id, 10)
		event.AccountID = strconv.FormatInt(accountID, 10)
		event.ChatID = strconv.FormatInt(chatID, 10)
		if messageID != 0 {
			event.MessageID = strconv.Itoa(messageID)
		}
		last = id
		events = append(events, event)
	}
	return events, max(high, after), false, rows.Err()
}
