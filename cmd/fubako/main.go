// Command fubako runs the mail store and its maintenance tools.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/maildir"
	"github.com/import-shiburin/fubako/internal/rebuild"
	"github.com/import-shiburin/fubako/internal/server"
)

var version = "dev"

const usage = `usage: fubako <command> [flags]

commands:
  serve           run the IMAP, LMTP, ManageSieve, auth and socketmap listeners
  import-maildir  copy a Dovecot Maildir into an account, keeping UIDs and flags
  rebuild         recreate an account's database rows from its objects and snapshot
  export-maildir  write an account as a Dovecot-readable Maildir
  hash-password   read a password from stdin and print its argon2id hash
  new-id          print a new account id
  version         print the version
`

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "serve":
		err = serve(ctx, args)
	case "import-maildir":
		err = importMaildir(ctx, args)
	case "rebuild":
		err = rebuildAccount(ctx, args)
	case "export-maildir":
		err = exportMaildir(ctx, args)
	case "hash-password":
		err = hashPassword()
	case "new-id":
		fmt.Println(uuid.Must(uuid.NewV7()))
	case "version":
		fmt.Println(version)
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func open(ctx context.Context, fs *flag.FlagSet, args []string) (*server.Server, error) {
	cfgPath := fs.String("config", "/etc/fubako/fubako.toml", "configuration file")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return nil, err
	}
	return server.Open(ctx, cfg)
}

func serve(ctx context.Context, args []string) error {
	s, err := open(ctx, flag.NewFlagSet("serve", flag.ExitOnError), args)
	if err != nil {
		return err
	}
	defer s.Close()
	slog.Info("fubako starting", "version", version)
	return s.Run(ctx)
}

func account(s *server.Server, name string) (*directory.Account, error) {
	if name == "" {
		return nil, errors.New("-account is required")
	}
	a := s.Core.Dir.ByName(name)
	if a == nil {
		return nil, fmt.Errorf("no account %q in the configuration", name)
	}
	return a, nil
}

func importMaildir(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("import-maildir", flag.ExitOnError)
	name := fs.String("account", "", "account login")
	dir := fs.String("maildir", "", "the account's Maildir++ root (holds cur/, new/ and dovecot-uidlist)")
	s, err := open(ctx, fs, args)
	if err != nil {
		return err
	}
	defer s.Close()
	a, err := account(s, *name)
	if err != nil {
		return err
	}
	if *dir == "" {
		return errors.New("-maildir is required")
	}
	return maildir.Import(ctx, s.Core, a, *dir)
}

func rebuildAccount(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("rebuild", flag.ExitOnError)
	name := fs.String("account", "", "account login")
	noSnapshot := fs.Bool("objects-only", false, "ignore the snapshot and rebuild from object metadata alone")
	s, err := open(ctx, fs, args)
	if err != nil {
		return err
	}
	defer s.Close()
	a, err := account(s, *name)
	if err != nil {
		return err
	}
	return rebuild.Account(ctx, s.Core, a, !*noSnapshot)
}

func exportMaildir(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("export-maildir", flag.ExitOnError)
	name := fs.String("account", "", "account login")
	out := fs.String("out", "", "directory to write the Maildir++ tree into; must be empty or missing")
	s, err := open(ctx, fs, args)
	if err != nil {
		return err
	}
	defer s.Close()
	a, err := account(s, *name)
	if err != nil {
		return err
	}
	if *out == "" {
		return errors.New("-out is required")
	}
	return maildir.Export(ctx, s.Core, a, *out)
}

func hashPassword() error {
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil && line == "" {
		return fmt.Errorf("reading the password from stdin: %w", err)
	}
	pw := strings.TrimRight(line, "\r\n")
	if pw == "" {
		return errors.New("empty password")
	}
	fmt.Println(directory.HashPassword(pw))
	return nil
}
