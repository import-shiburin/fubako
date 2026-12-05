// Package listener runs the accept loop of the hand-written protocol servers.
package listener

import (
	"errors"
	"log/slog"
	"net"
	"runtime/debug"
	"syscall"
	"time"
)

// Serve calls handle in a goroutine for each connection until ln is closed.
// Running out of descriptors or buffers pauses accepting instead of ending it,
// and a panic closes its connection instead of the process.
func Serve(ln net.Listener, handle func(net.Conn)) error {
	var delay time.Duration
	for {
		c, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			if !exhausted(err) {
				return err
			}
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			slog.Warn("listener: accept failed, retrying", "addr", ln.Addr().String(), "in", delay, "err", err)
			time.Sleep(delay)
			continue
		}
		delay = 0
		go func() {
			defer c.Close()
			defer func() {
				if v := recover(); v != nil {
					slog.Error("listener: panic serving a connection", "addr", ln.Addr().String(), "panic", v, "stack", string(debug.Stack()))
				}
			}()
			handle(c)
		}()
	}
}

func exhausted(err error) bool {
	for _, errno := range []error{syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM} {
		if errors.Is(err, errno) {
			return true
		}
	}
	return false
}
