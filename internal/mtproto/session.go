package mtproto

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

type secureSession struct {
	path string
	mu   sync.Mutex
}

func (s *secureSession) LoadSession(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.path)
	if os.IsNotExist(err) {
		return nil, session.ErrNotFound
	}
	return data, err
}

func (s *secureSession) StoreSession(_ context.Context, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Dir(s.path)
	file, err := os.CreateTemp(dir, ".session-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(data)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), s.path); err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func lockSession(dir string) (*secureSession, func(), error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, nil, fmt.Errorf("session directory must be private (0700)")
	}
	lock, err := os.OpenFile(filepath.Join(dir, "session.lock"), os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, nil, err
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		return nil, nil, fmt.Errorf("session lock: %w", err)
	}
	unlock := func() { _ = lock.Close() }
	path := filepath.Join(dir, "session.json")
	if info, err = os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			unlock()
			return nil, nil, fmt.Errorf("session file must be a private regular file (0600)")
		}
	} else if !os.IsNotExist(err) {
		unlock()
		return nil, nil, err
	}
	return &secureSession{path: path}, unlock, nil
}

type Config struct {
	AppID      int
	AppHash    string
	SessionDir string
}

func newTelegramClient(cfg Config, options telegram.Options) *telegram.Client {
	options.Device.DeviceModel = "Gateway"
	// Telegram X GitHub release v0.29.2.1834-beta.
	options.Device.AppVersion = "0.29.2.1834"
	return telegram.NewClient(cfg.AppID, cfg.AppHash, options)
}

func Login(ctx context.Context, cfg Config) error {
	storage, unlock, err := lockSession(cfg.SessionDir)
	if err != nil {
		return err
	}
	defer unlock()
	if !term.IsTerminal(int(os.Stdin.Fd())) {
		return fmt.Errorf("login requires an interactive terminal")
	}
	c := newTelegramClient(cfg, telegram.Options{SessionStorage: storage, NoUpdates: true})
	return c.Run(ctx, func(ctx context.Context) error {
		return c.Auth().IfNecessary(ctx, auth.NewFlow(terminalAuth{}, auth.SendCodeOptions{}))
	})
}

type terminalAuth struct{}

func (terminalAuth) Phone(context.Context) (string, error) {
	fmt.Fprint(os.Stderr, "Phone number: ")
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	return strings.TrimSpace(line), err
}

func readSecret(prompt string) (string, error) {
	fmt.Fprint(os.Stderr, prompt)
	value, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	return strings.TrimSpace(string(value)), err
}

func (terminalAuth) Code(context.Context, *tg.AuthSentCode) (string, error) {
	return readSecret("Telegram code: ")
}
func (terminalAuth) Password(context.Context) (string, error) {
	return readSecret("Two-step verification password: ")
}
func (terminalAuth) SignUp(context.Context) (auth.UserInfo, error) {
	return auth.UserInfo{}, fmt.Errorf("use an existing Telegram account")
}
func (terminalAuth) AcceptTermsOfService(context.Context, tg.HelpTermsOfService) error {
	return fmt.Errorf("use an existing Telegram account")
}
