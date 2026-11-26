package store

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/mytecor/telegram-gateway/client"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

var ErrCursorAhead = errors.New("cursor exceeds journal high water mark")

type Store struct {
	Pool      *pgxpool.Pool
	JournalID string
	CursorKey []byte
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	s := &Store{Pool: pool}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext(current_schema()), 987135)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, schema); err != nil {
			return err
		}
		id, key := make([]byte, 16), make([]byte, 32)
		if _, err := rand.Read(id); err != nil {
			return err
		}
		if _, err := rand.Read(key); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO journal(id,cursor_key) VALUES($1,$2) ON CONFLICT DO NOTHING", hex.EncodeToString(id), key); err != nil {
			return err
		}
		return tx.QueryRow(ctx, "SELECT id,cursor_key FROM journal").Scan(&s.JournalID, &s.CursorKey)
	})
	if err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// LockServe owns a database-level lease for the lifetime of the collector.
// Close the dedicated connection to release the lock even after cancellation.
func (s *Store) LockServe(ctx context.Context) (func(), error) {
	conn, err := pgx.ConnectConfig(ctx, s.Pool.Config().ConnConfig.Copy())
	if err != nil {
		return nil, err
	}
	closeConn := func() { _ = conn.Close(context.Background()) }
	var locked bool
	err = conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtext(current_schema()), 987136)").Scan(&locked)
	if err != nil || !locked {
		closeConn()
		if err == nil {
			err = fmt.Errorf("another collector owns this database")
		}
		return nil, err
	}
	return closeConn, nil
}

func (s *Store) BindSources(ctx context.Context, accountID int64, chats []int64, runID string) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE journal SET account_id=$1 WHERE account_id IS NULL OR account_id=$1", accountID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("journal belongs to a different Telegram account")
		}
		rows, err := tx.Query(ctx, "SELECT chat_id FROM sources WHERE NOT active AND chat_id=ANY($1::bigint[])", chats)
		if err != nil {
			return err
		}
		resumed, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		for _, chatID := range resumed {
			if err := appendEvent(ctx, tx, accountID, chatID, 0, client.Resync, "resumed:"+runID, nil, "source_reenabled"); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, "UPDATE sources SET active=false WHERE active AND NOT (chat_id=ANY($1::bigint[]))", chats); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO sources(chat_id,account_id) SELECT unnest($1::bigint[]), $2 ON CONFLICT(chat_id) DO UPDATE SET active=true", chats, accountID)
		return err
	})
}

func (s *Store) ClientSubscriptions(ctx context.Context, clientName string) ([]int64, error) {
	rows, err := s.Pool.Query(ctx, "SELECT chat_id FROM client_subscriptions WHERE client_name=$1 ORDER BY chat_id", clientName)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (s *Store) AllSubscribedChats(ctx context.Context) ([]int64, error) {
	rows, err := s.Pool.Query(ctx, "SELECT DISTINCT chat_id FROM client_subscriptions ORDER BY chat_id")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (s *Store) SubscribeClient(ctx context.Context, clientName string, accountID, chatID int64, key string) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO client_subscriptions(client_name,chat_id) VALUES($1,$2)
			ON CONFLICT(client_name,chat_id) DO NOTHING`, clientName, chatID); err != nil {
			return err
		}
		var active bool
		err := tx.QueryRow(ctx, "SELECT active FROM sources WHERE chat_id=$1", chatID).Scan(&active)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil && !active {
			if err := appendEvent(ctx, tx, accountID, chatID, 0, client.Resync, "resumed:"+key, nil, "source_reenabled"); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO sources(chat_id,account_id,active) VALUES($1,$2,true)
			ON CONFLICT(chat_id) DO UPDATE SET active=true`, chatID, accountID)
		return err
	})
}

func (s *Store) UnsubscribeClient(ctx context.Context, clientName string, chatID int64, keepSourceActive bool) (deactivated bool, err error) {
	err = s.write(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM client_subscriptions WHERE client_name=$1 AND chat_id=$2", clientName, chatID); err != nil {
			return err
		}
		if keepSourceActive {
			return nil
		}
		var stillUsed bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM client_subscriptions WHERE chat_id=$1)", chatID).Scan(&stillUsed); err != nil {
			return err
		}
		if stillUsed {
			return nil
		}
		tag, err := tx.Exec(ctx, "UPDATE sources SET active=false WHERE chat_id=$1 AND active", chatID)
		if err != nil {
			return err
		}
		deactivated = tag.RowsAffected() > 0
		return nil
	})
	return deactivated, err
}

func (s *Store) write(ctx context.Context, apply func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// Assign event IDs while holding this lock through COMMIT. A sequence
		// alone can expose a later ID before an earlier writer commits.
		if _, err := tx.Exec(ctx, "SELECT id FROM journal FOR UPDATE"); err != nil {
			return err
		}
		return apply(tx)
	})
}
