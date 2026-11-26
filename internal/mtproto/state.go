package mtproto

import (
	"context"
	"errors"
	"fmt"

	"github.com/gotd/td/telegram/updates"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type stateStorage struct{ db *pgxpool.Pool }

func (s stateStorage) GetState(ctx context.Context, id int64) (v updates.State, found bool, err error) {
	err = s.db.QueryRow(ctx, "SELECT pts,qts,date,seq FROM update_state WHERE account_id=$1", id).Scan(&v.Pts, &v.Qts, &v.Date, &v.Seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, false, nil
	}
	return v, err == nil, err
}

func (s stateStorage) SetState(ctx context.Context, id int64, v updates.State) error {
	_, err := s.db.Exec(ctx, `INSERT INTO update_state(account_id,pts,qts,date,seq) VALUES($1,$2,$3,$4,$5)
		ON CONFLICT(account_id) DO UPDATE SET pts=$2,qts=$3,date=$4,seq=$5`, id, v.Pts, v.Qts, v.Date, v.Seq)
	return err
}

func (s stateStorage) set(ctx context.Context, id int64, fields string, args ...any) error {
	tag, err := s.db.Exec(ctx, "UPDATE update_state SET "+fields+" WHERE account_id=$1", append([]any{id}, args...)...)
	if err == nil && tag.RowsAffected() != 1 {
		return fmt.Errorf("Telegram update state missing")
	}
	return err
}

func (s stateStorage) SetPts(ctx context.Context, id int64, v int) error {
	return s.set(ctx, id, "pts=$2", v)
}
func (s stateStorage) SetQts(ctx context.Context, id int64, v int) error {
	return s.set(ctx, id, "qts=$2", v)
}
func (s stateStorage) SetDate(ctx context.Context, id int64, v int) error {
	return s.set(ctx, id, "date=$2", v)
}
func (s stateStorage) SetSeq(ctx context.Context, id int64, v int) error {
	return s.set(ctx, id, "seq=$2", v)
}
func (s stateStorage) SetDateSeq(ctx context.Context, id int64, d, q int) error {
	return s.set(ctx, id, "date=$2,seq=$3", d, q)
}

func (s stateStorage) GetChannelPts(ctx context.Context, id, ch int64) (int, bool, error) {
	var n *int
	err := s.db.QueryRow(ctx, "SELECT pts FROM channel_state WHERE account_id=$1 AND channel_id=$2", id, ch).Scan(&n)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && n == nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return *n, true, nil
}

func (s stateStorage) SetChannelPts(ctx context.Context, id, ch int64, pts int) error {
	_, err := s.db.Exec(ctx, `INSERT INTO channel_state(account_id,channel_id,pts) VALUES($1,$2,$3)
		ON CONFLICT(account_id,channel_id) DO UPDATE SET pts=EXCLUDED.pts`, id, ch, pts)
	return err
}

func (s stateStorage) ForEachChannels(ctx context.Context, id int64, f func(context.Context, int64, int) error) error {
	rows, err := s.db.Query(ctx, "SELECT channel_id,pts FROM channel_state WHERE account_id=$1 AND pts IS NOT NULL", id)
	if err != nil {
		return err
	}
	type channel struct {
		ID  int64
		Pts int
	}
	channels, err := pgx.CollectRows(rows, pgx.RowToStructByPos[channel])
	if err != nil {
		return err
	}
	for _, c := range channels {
		if err := f(ctx, c.ID, c.Pts); err != nil {
			return err
		}
	}
	return nil
}

func (s stateStorage) SetChannelAccessHash(ctx context.Context, id, ch, hash int64) error {
	_, err := s.db.Exec(ctx, `INSERT INTO channel_state(account_id,channel_id,access_hash) VALUES($1,$2,$3)
		ON CONFLICT(account_id,channel_id) DO UPDATE SET access_hash=EXCLUDED.access_hash`, id, ch, hash)
	return err
}

func (s stateStorage) GetChannelAccessHash(ctx context.Context, id, ch int64) (int64, bool, error) {
	var hash *int64
	err := s.db.QueryRow(ctx, "SELECT access_hash FROM channel_state WHERE account_id=$1 AND channel_id=$2", id, ch).Scan(&hash)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && hash == nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return *hash, true, nil
}

func (s stateStorage) SetUserAccessHash(ctx context.Context, id, user, hash int64) error {
	_, err := s.db.Exec(ctx, `INSERT INTO user_access_hash(account_id,user_id,access_hash) VALUES($1,$2,$3)
		ON CONFLICT(account_id,user_id) DO UPDATE SET access_hash=EXCLUDED.access_hash`, id, user, hash)
	return err
}

func (s stateStorage) GetUserAccessHash(ctx context.Context, id, user int64) (hash int64, found bool, err error) {
	err = s.db.QueryRow(ctx, "SELECT access_hash FROM user_access_hash WHERE account_id=$1 AND user_id=$2", id, user).Scan(&hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	return hash, err == nil, err
}
