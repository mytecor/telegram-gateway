CREATE TABLE IF NOT EXISTS journal (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    id text NOT NULL,
    cursor_key bytea NOT NULL,
    account_id bigint
);

CREATE TABLE IF NOT EXISTS sources (
    chat_id bigint PRIMARY KEY,
    account_id bigint NOT NULL,
    active boolean NOT NULL DEFAULT true
);

CREATE TABLE IF NOT EXISTS client_subscriptions (
    client_name text NOT NULL,
    chat_id bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (client_name, chat_id)
);

CREATE TABLE IF NOT EXISTS events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id bigint NOT NULL,
    chat_id bigint NOT NULL,
    message_id integer NOT NULL DEFAULT 0,
    type text NOT NULL,
    dedup_key text NOT NULL,
    payload jsonb,
    reason text NOT NULL DEFAULT '',
    UNIQUE (account_id, chat_id, dedup_key)
);

CREATE INDEX IF NOT EXISTS events_chat_id_idx ON events (chat_id, id);
CREATE INDEX IF NOT EXISTS events_deleted_idx
    ON events (account_id, chat_id, message_id) WHERE type='message.deleted';

-- Basic group message IDs are unique within an account. A peerless deletion
-- can arrive before history has established the chat, so keep it separately.
CREATE TABLE IF NOT EXISTS basic_messages (
    account_id bigint NOT NULL,
    message_id integer NOT NULL,
    chat_id bigint,
    deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (account_id, message_id)
);

CREATE TABLE IF NOT EXISTS update_state (
    account_id bigint PRIMARY KEY,
    pts integer NOT NULL,
    qts integer NOT NULL,
    date integer NOT NULL,
    seq integer NOT NULL
);

CREATE TABLE IF NOT EXISTS channel_state (
    account_id bigint NOT NULL,
    channel_id bigint NOT NULL,
    access_hash bigint,
    pts integer,
    PRIMARY KEY (account_id, channel_id)
);

CREATE TABLE IF NOT EXISTS user_access_hash (
    account_id bigint NOT NULL,
    user_id bigint NOT NULL,
    access_hash bigint NOT NULL,
    PRIMARY KEY (account_id, user_id)
);
