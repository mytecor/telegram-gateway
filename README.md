# Telegram Gateway

Telegram Gateway reads basic groups, supergroups, and channels through one Telegram user account. PostgreSQL stores the event journal and sync checkpoints. The gateway fetches message history and runs text searches on demand through MTProto. Each consumer manages its subscriptions, read cursors, and files.

[HTTP API specification](api/openapi.yaml) · [Go client](client/client.go)

## Run locally

You need Go 1.27.1, PostgreSQL, and a Telegram application's API ID and hash. Copy `config.example.json` to `config.json` and list the chats each client can access as Telegram dialog ID strings, or `"*"` to allow a client to discover and dynamically subscribe to any group or channel the Telegram account belongs to (with optional `deny_chat_ids` exclusions; private user chats are never exposed). The Telegram account must have access to those chats. Clients can subscribe or unsubscribe at runtime via `PUT /v1/subscriptions/{chatId}` and `DELETE /v1/subscriptions/{chatId}`; subscriptions are persisted in PostgreSQL across restarts. You can add a separate client with its own key for manual requests.

```sh
docker compose up -d --wait db
export DATABASE_URL='postgres://telegram:telegram-local@127.0.0.1:55439/telegram?sslmode=disable'
export TELEGRAM_API_ID='...'
export TELEGRAM_API_HASH='...'
export TELEGRAM_APARTMENTS_KEY="$(openssl rand -hex 32)"
export TELEGRAM_SEARCH_KEY="$(openssl rand -hex 32)"

go build -o bin/telegram-gateway ./cmd/telegram-gateway
./bin/telegram-gateway login
./bin/telegram-gateway serve
```

`login` prompts for your phone number, confirmation code, and two-step verification password if enabled. The gateway stores the session file in `data/account`, a directory with mode `0700`. Stop `serve` before running `login`. By default, the gateway listens on `127.0.0.1:8080`. Use `TELEGRAM_CONFIG` to set the configuration file, `TELEGRAM_SESSION_DIR` to set the session directory, and `TELEGRAM_LISTEN` to set the listen address. Restart the gateway after changing its configuration.

To run the gateway in Docker, use the same configuration file and Telegram environment variables.

```sh
docker compose run --rm telegram login
docker compose up -d telegram
```

Compose stores the session in a separate volume and publishes the HTTP port on the loopback interface only. It passes both client keys from the environment. If you add a client, pass its key's environment variable to the container. `serve` applies the database schema at startup. To apply it separately, run `migrate` with `DATABASE_URL`.

## Read and import messages

```sh
curl -fsS -H "Authorization: Bearer ${TELEGRAM_SEARCH_KEY}" \
  http://127.0.0.1:8080/v1/chats

curl -fsS -H "Authorization: Bearer ${TELEGRAM_SEARCH_KEY}" \
  -H 'Content-Type: application/json' -d '{"from":"latest"}' \
  http://127.0.0.1:8080/v1/events/query
```

1. Before your first history import, request and save a cursor with `from: "latest"`. If your chat selection changes, request a cursor for the new filter.
2. Page through each chat's history by passing `next_before_id` as `before_id` on the next request. Stop once you have enough history or the response has no continuation. Save import progress separately for each chat. An empty page can still have a continuation when you filter by topic. `topic_id=1` selects a forum's General topic.
3. Apply events after the saved cursor. Creation and edit events carry the full message. Deletion events carry the message key. When history and events overlap, keep newer edits and confirmed deletions in your local projection.
4. Save `next_cursor` even when a filtered page contains no events. Save it in the same transaction as the projection update. If you write to another system, advance the cursor after successfully applying the page idempotently.
5. When you receive `resync_required`, get a fresh cursor, catch up on history, and use `lookup` to recheck IDs you already know in the affected chats. For HTTP 410, follow the same procedure for all selected chats. A missing ID on a history page does not confirm deletion. If `lookup` returns HTTP 503, leave local records as they are.

The gateway retains the full journal. A request without a cursor starts at the beginning. `resync_required` events bypass event type and account filters while respecting the selected and permitted chats. You can replay recorded events with the same cursor. If Telegram no longer returns the missing updates, reconciliation recovers the current state available from Telegram. Intermediate message versions may no longer be available.

The media proxy streams photos up to 20 MiB and videos of any size by the media ID in the message. Each single HTTP response is bounded to 100 MiB for videos; clients should fetch larger videos with single byte `Range` requests (`206 Partial Content`) and enforce their own storage size limits. Consumers should save files they need to keep after a message is deleted.

## Chat descriptions and invitations

These calls use the same bearer credentials and chat permissions as history. Use a configured or subscribed chat.

- `GET /v1/chats/{chatId}/info` returns the current `about` and optional public `username`.
- `GET /v1/chats/{chatId}/messages/{messageId}/author` returns the sending user's `author_id`, `about` and optional `username`. A missing message or a post without a visible user returns `404 author_not_found`.
- `POST /v1/chats/{chatId}/invites/check` accepts `{"hash":"example_hash"}` with the part after `t.me/+` or `t.me/joinchat/`. Keep this value out of logs. Only a confirmed match for the specified chat returns `{"matches":true}`. Expired, invalid and unrelated invitations return false. The check never joins a chat or creates an invitation.

## Tests and build checks

```sh
go test ./...
docker compose up -d --wait db
TELEGRAM_TEST_DATABASE_URL='postgres://telegram:telegram-local@127.0.0.1:55439/telegram?sslmode=disable' go test -count=1 ./...
docker build -t telegram-gateway:local .
```

If Docker is short on memory, build the binary on the host and package it with the same Dockerfile. These commands target Linux arm64. For Linux amd64, change `arm64` to `amd64` in the output path, `GOARCH`, and `--platform`.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath \
  -o bin/telegram-gateway-linux-arm64 ./cmd/telegram-gateway
docker build --platform linux/arm64 -t telegram-gateway:local \
  --build-arg TELEGRAM_BINARY_STAGE=prebuilt .
```

Tests create isolated PostgreSQL schemas. Two consumers read the journal over HTTP. The `gotd` tests use simulated Telegram responses and inject PostgreSQL failures at two points, before an event commit and after the event has been committed but before its MTProto checkpoint is saved.

For a live Telegram test, use a separate session and a test group with a forum topic. Post an album with a caption and a video. Check the history and the second page of search results. Edit and delete a message, then check the journal with both client keys. Request a range from inside the video and confirm that the response contains only that range. Production data migration and integration with the existing projects are separate steps.
