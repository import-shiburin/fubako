// Package server wires the configuration into running listeners.
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/benbjohnson/litestream"
	lss3 "github.com/benbjohnson/litestream/s3"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/pires/go-proxyproto"

	"github.com/import-shiburin/fubako/internal/authd"
	"github.com/import-shiburin/fubako/internal/blob"
	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/imapd"
	"github.com/import-shiburin/fubako/internal/lmtp"
	"github.com/import-shiburin/fubako/internal/managesieve"
	"github.com/import-shiburin/fubako/internal/rspamd"
	"github.com/import-shiburin/fubako/internal/sieve"
	"github.com/import-shiburin/fubako/internal/socketmap"
	"github.com/import-shiburin/fubako/internal/store"
)

type Server struct {
	Cfg   *config.Config
	Core  *core.Core
	Sieve *sieve.Engine

	replicas []*litestream.Store
	tls      *tls.Config
}

// Open connects to storage and restores replicated sqlite shards that are
// missing locally. It does not listen yet.
func Open(ctx context.Context, cfg *config.Config) (*Server, error) {
	dir, err := directory.New(cfg)
	if err != nil {
		return nil, err
	}
	s3c := cfg.Storage.S3
	blobs, err := blob.Open(ctx, blob.Options{
		Bucket: s3c.Bucket, Prefix: s3c.Prefix, Region: s3c.Region, Endpoint: s3c.Endpoint, PathStyle: s3c.PathStyle,
		CacheDir: cfg.Storage.CacheDir, CacheSize: cfg.Storage.CacheSize,
	})
	if err != nil {
		return nil, err
	}
	s := &Server{Cfg: cfg}
	c := &core.Core{Dir: dir, Shards: map[string]*store.Store{}, Blobs: blobs, MaxSize: cfg.Limits.MaxMessageSize}
	for _, su := range cfg.SpecialUse {
		c.Defaults = append(c.Defaults, store.DefaultMailbox{Name: su.Name, SpecialUse: su.Use})
		if su.ExpireDays > 0 {
			c.Expiry = append(c.Expiry, core.Expiry{Mailbox: su.Name, After: time.Duration(su.ExpireDays) * 24 * time.Hour})
		}
	}
	var rules []store.VirtualRule
	for _, v := range cfg.Virtual {
		rules = append(rules, store.VirtualRule{Name: v.Name, SpecialUse: v.SpecialUse, Match: v.Match, Exclude: v.Exclude})
	}
	if cfg.Rspamd.Controller != "" {
		password := ""
		if cfg.Rspamd.PasswordEnv != "" {
			password = os.Getenv(cfg.Rspamd.PasswordEnv)
		}
		c.Learner = rspamd.New(strings.TrimSuffix(cfg.Rspamd.Controller, "/"), password)
	}
	for _, sh := range cfg.Shards {
		opts := store.Options{Driver: store.Driver(sh.Driver), DSN: sh.Path, Separator: cfg.HierarchySeparator, Virtual: rules}
		if sh.Driver == "postgres" {
			opts.DSN = os.Getenv(sh.DSNEnv)
		} else if sh.Replicate {
			ls, err := replicate(ctx, cfg, sh)
			if err != nil {
				s.Close()
				return nil, fmt.Errorf("shard %s: %w", sh.Name, err)
			}
			s.replicas = append(s.replicas, ls)
		}
		st, err := store.Open(ctx, opts)
		if err != nil {
			s.Close()
			return nil, fmt.Errorf("shard %s: %w", sh.Name, err)
		}
		c.Shards[sh.Name] = st
	}
	s.Core = c
	for _, a := range dir.Accounts() {
		if err := c.Ensure(ctx, a); err != nil {
			s.Close()
			return nil, err
		}
	}
	if s.Sieve, err = sieve.New(cfg.Sieve.Before, cfg.Sieve.RedirectSMTP != ""); err != nil {
		s.Close()
		return nil, err
	}
	if cfg.TLS.Cert != "" {
		r := &certReloader{cert: cfg.TLS.Cert, key: cfg.TLS.Key}
		if _, err := r.load(); err != nil {
			s.Close()
			return nil, err
		}
		s.tls = &tls.Config{GetCertificate: r.get, MinVersion: tls.VersionTLS12}
	}
	return s, nil
}

// replicate restores a sqlite shard from S3 when its file is missing, then
// streams its changes there.
func replicate(ctx context.Context, cfg *config.Config, sh config.Shard) (*litestream.Store, error) {
	s3c := cfg.Storage.S3
	client := func() *lss3.ReplicaClient {
		c := lss3.NewReplicaClient()
		c.Bucket, c.Region, c.Endpoint, c.ForcePathStyle = s3c.Bucket, s3c.Region, s3c.Endpoint, s3c.PathStyle
		c.Path = path.Join(s3c.Prefix, "litestream", sh.Name)
		return c
	}
	if _, err := os.Stat(sh.Path); errors.Is(err, os.ErrNotExist) {
		rc := client()
		if err := rc.Init(ctx); err != nil {
			return nil, err
		}
		opt := litestream.NewRestoreOptions()
		opt.OutputPath = sh.Path
		err := litestream.NewReplicaWithClient(nil, rc).Restore(ctx, opt)
		switch {
		case err == nil:
			slog.Warn("server: restored shard database from its replica", "shard", sh.Name)
		case errors.Is(err, litestream.ErrTxNotAvailable), errors.Is(err, litestream.ErrNoSnapshots):
			slog.Info("server: no replica yet, starting an empty shard", "shard", sh.Name)
		default:
			return nil, fmt.Errorf("restore: %w", err)
		}
	} else if err != nil {
		return nil, err
	}
	db := litestream.NewDB(sh.Path)
	db.Replica = litestream.NewReplicaWithClient(db, client())
	ls := litestream.NewStore([]*litestream.DB{db}, litestream.DefaultCompactionLevels)
	if err := ls.Open(ctx); err != nil {
		return nil, err
	}
	return ls, nil
}

// Close releases storage. Litestream goes last: it must not close while the
// application still holds connections to the database.
func (s *Server) Close() {
	if s.Core != nil {
		for _, st := range s.Core.Shards {
			st.Close()
		}
	}
	for _, ls := range s.replicas {
		if err := ls.Close(context.Background()); err != nil {
			slog.Error("server: closing replication", "err", err)
		}
	}
}

// SieveExtensions lists what ManageSieve advertises.
var SieveExtensions = []string{
	"body", "comparator-i;ascii-casemap", "comparator-i;ascii-numeric", "comparator-i;octet", "comparator-i;unicode-casemap",
	"copy", "encoded-character", "envelope", "environment", "ereject", "fileinto", "imap4flags", "regex", "reject",
	"relational", "subaddress", "variables",
}

// Run listens until ctx ends.
func (s *Server) Run(ctx context.Context) error {
	cfg, c := s.Cfg, s.Core
	for _, a := range c.Dir.Accounts() {
		if err := c.CheckRecorded(ctx, a); err != nil {
			return err
		}
	}
	var proxied proxyproto.ConnPolicyFunc
	if len(cfg.Listen.ProxyTrusted) > 0 {
		var err error
		if proxied, err = proxyproto.TrustProxyHeaderFromRanges(cfg.Listen.ProxyTrusted); err != nil {
			return fmt.Errorf("listen.proxy_trusted: %w", err)
		}
	}
	throttle := directory.NewThrottle()
	var wg sync.WaitGroup
	var listeners []net.Listener
	var closers []func()
	errs := make(chan error, 8)
	serve := func(name, addr string, wrapTLS, proxy bool, fn func(net.Listener) error) error {
		if addr == "" {
			return nil
		}
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if proxy && proxied != nil {
			ln = &proxyproto.Listener{Listener: ln, ConnPolicy: proxied}
		}
		if wrapTLS {
			ln = tls.NewListener(ln, s.tls)
		}
		listeners = append(listeners, ln)
		slog.Info("server: listening", "service", name, "addr", ln.Addr().String())
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(ln); err != nil && !errors.Is(err, net.ErrClosed) {
				errs <- fmt.Errorf("%s: %w", name, err)
			}
		}()
		return nil
	}

	imapSrv := (&imapd.Server{Core: c, Throttle: throttle, Sep: cfg.HierarchySeparator, TLS: s.tls})
	imapPlain, imapTLS := imapSrv.New(), imapSrv.New()
	lmtpSrv := (&lmtp.Server{Core: c, Sieve: s.Sieve, Hostname: cfg.Hostname, RedirectSMTP: cfg.Sieve.RedirectSMTP}).SMTP()
	closers = append(closers, func() { lmtpSrv.Close() })
	// proxy: clients may come through a proxy that sends the PROXY protocol
	// header; the MTA-facing listeners are reached directly
	start := []struct {
		name, addr string
		tls, proxy bool
		fn         func(net.Listener) error
	}{
		{"imap", cfg.Listen.IMAP, false, true, imapPlain.Serve},
		{"imaps", cfg.Listen.IMAPS, true, true, imapTLS.Serve},
		{"lmtp", cfg.Listen.LMTP, false, false, lmtpSrv.Serve},
		{"managesieve", cfg.Listen.ManageSieve, false, true, (&managesieve.Server{
			Core: c, Sieve: s.Sieve, Throttle: throttle, TLS: s.tls, MaxSize: cfg.Sieve.MaxScriptSize, Extensions: SieveExtensions,
		}).Serve},
		{"auth", cfg.Listen.Auth, false, false, (&authd.Server{Dir: c.Dir, Throttle: throttle}).Serve},
		{"socketmap", cfg.Listen.Socketmap, false, false, (&socketmap.Server{Dir: c.Dir}).Serve},
	}
	for _, l := range start {
		if err := serve(l.name, l.addr, l.tls, l.proxy, l.fn); err != nil {
			for _, ln := range listeners {
				ln.Close()
			}
			return err
		}
	}
	bg, stopBG := context.WithCancel(context.Background())
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.Run(bg)
	}()

	var err error
	select {
	case <-ctx.Done():
	case err = <-errs:
	}
	for _, ln := range listeners {
		ln.Close()
	}
	for _, f := range closers {
		f()
	}
	for _, srv := range []*imapserver.Server{imapPlain, imapTLS} {
		srv.Close()
	}
	stopBG()
	wg.Wait()
	return err
}

// certReloader serves the certificate files, rereading them when they change.
type certReloader struct {
	cert, key string

	mu      sync.Mutex
	cur     *tls.Certificate
	mtime   time.Time
	checked time.Time
}

func (r *certReloader) load() (*tls.Certificate, error) {
	info, err := os.Stat(r.cert)
	if err != nil {
		return nil, err
	}
	c, err := tls.LoadX509KeyPair(r.cert, r.key)
	if err != nil {
		return nil, err
	}
	r.cur, r.mtime = &c, info.ModTime()
	return r.cur, nil
}

func (r *certReloader) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Since(r.checked) < time.Minute {
		return r.cur, nil
	}
	r.checked = time.Now()
	if info, err := os.Stat(r.cert); err == nil && !info.ModTime().Equal(r.mtime) {
		if _, err := r.load(); err != nil {
			slog.Error("server: reloading TLS certificate failed, keeping the old one", "err", err)
		}
	}
	return r.cur, nil
}
