package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mytecor/telegram-gateway/internal/httpapi"
	"github.com/mytecor/telegram-gateway/internal/mtproto"
	"github.com/mytecor/telegram-gateway/internal/store"
)

type accessConfig struct {
	TokenEnv    string   `json:"token_env"`
	ChatIDs     []string `json:"chat_ids"`
	DenyChatIDs []string `json:"deny_chat_ids,omitempty"`
}

type config struct {
	Clients map[string]accessConfig `json:"clients"`
}

func loadAccess(path string) ([]httpapi.Access, []int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var cfg config
	if err := decoder.Decode(&cfg); err != nil {
		return nil, nil, err
	}
	if decoder.Decode(new(any)) != io.EOF || len(cfg.Clients) == 0 {
		return nil, nil, fmt.Errorf("configure at least one client")
	}
	var access []httpapi.Access
	var allChats []int64
	tokens := make(map[string]bool)
	for name, input := range cfg.Clients {
		token := os.Getenv(input.TokenEnv)
		if name == "" || len(token) < 24 || strings.ContainsAny(token, " \t\r\n") || len(input.ChatIDs) == 0 {
			return nil, nil, fmt.Errorf("client %q requires a token of at least 24 characters and allowed chats", name)
		}
		if tokens[token] {
			return nil, nil, fmt.Errorf("client %q must have its own token", name)
		}
		tokens[token] = true
		item := httpapi.Access{Name: name, Token: token}
		for _, chat := range input.ChatIDs {
			if chat == "*" {
				item.AllowAll = true
				continue
			}
			id, err := httpapi.ChatID(chat)
			if err != nil {
				return nil, nil, fmt.Errorf("invalid dialog ID %q for %q", chat, name)
			}
			item.Chats = append(item.Chats, id)
		}
		for _, chat := range input.DenyChatIDs {
			id, err := httpapi.ChatID(chat)
			if err != nil {
				return nil, nil, fmt.Errorf("invalid deny dialog ID %q for %q", chat, name)
			}
			item.DenyChats = append(item.DenyChats, id)
		}
		access = append(access, item)
		allChats = append(allChats, item.Chats...)
	}
	slices.Sort(allChats)
	return access, slices.Compact(allChats), nil
}

func envOr(name, value string) string {
	if env := os.Getenv(name); env != "" {
		return env
	}
	return value
}

func telegramConfig() (mtproto.Config, error) {
	id, err := strconv.Atoi(os.Getenv("TELEGRAM_API_ID"))
	hash := os.Getenv("TELEGRAM_API_HASH")
	if err != nil || id <= 0 || hash == "" {
		return mtproto.Config{}, fmt.Errorf("set TELEGRAM_API_ID and TELEGRAM_API_HASH")
	}
	return mtproto.Config{AppID: id, AppHash: hash, SessionDir: envOr("TELEGRAM_SESSION_DIR", "data/account")}, nil
}

func serveHTTP(ctx context.Context, addr string, handler http.Handler) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		IdleTimeout: 60 * time.Second, WriteTimeout: 65 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	stopped := make(chan struct{})
	defer close(stopped)
	go func() {
		select {
		case <-ctx.Done():
			drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if server.Shutdown(drain) != nil {
				_ = server.Close()
			}
		case <-stopped:
		}
	}()
	slog.Info("HTTP listening", "address", listener.Addr())
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func run(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: telegram-gateway login | serve | migrate")
	}
	switch args[0] {
	case "login":
		config, err := telegramConfig()
		if err != nil {
			return err
		}
		return mtproto.Login(ctx, config)
	case "serve", "migrate":
		dsn := os.Getenv("DATABASE_URL")
		if dsn == "" {
			return fmt.Errorf("set DATABASE_URL")
		}
		startup, cancel := context.WithTimeout(ctx, 15*time.Second)
		db, err := store.Open(startup, dsn)
		cancel()
		if err != nil {
			return err
		}
		defer db.Pool.Close()
		if args[0] == "migrate" {
			return nil
		}
		cfg, err := telegramConfig()
		if err != nil {
			return err
		}
		clients, chats, err := loadAccess(envOr("TELEGRAM_CONFIG", "config.json"))
		if err != nil {
			return err
		}
		subCtx, subCancel := context.WithTimeout(ctx, 15*time.Second)
		subscribed, err := db.AllSubscribedChats(subCtx)
		subCancel()
		if err != nil {
			return err
		}
		chats = append(chats, subscribed...)
		slices.Sort(chats)
		chats = slices.Compact(chats)
		return mtproto.Serve(ctx, cfg, db, chats, func(ctx context.Context, backend *mtproto.Backend) error {
			return serveHTTP(ctx, envOr("TELEGRAM_LISTEN", "127.0.0.1:8080"), httpapi.New(db, backend, clients))
		})
	default:
		return fmt.Errorf("usage: telegram-gateway login | serve | migrate")
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("telegram-gateway stopped", "error", err)
		os.Exit(1)
	}
}
