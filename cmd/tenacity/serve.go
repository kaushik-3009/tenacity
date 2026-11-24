package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/kaushik-3009/tenacity/internal/server"
)

// listenFlags are the server's network and access flags (ADR-0025).
type listenFlags struct {
	addr     *string
	keys     *string
	tlsCert  *string
	tlsKey   *string
	insecure *bool
}

func netFlags(fs *flag.FlagSet, addr *string) listenFlags {
	return listenFlags{
		addr:     addr,
		keys:     fs.String("auth-keys", "", "API keys file (see `tenacity keygen`); every request then needs a key. Default: $TENACITY_AUTH_KEYS"),
		tlsCert:  fs.String("tls-cert", "", "serve HTTPS with this PEM certificate (needs -tls-key)"),
		tlsKey:   fs.String("tls-key", "", "PEM private key for -tls-cert"),
		insecure: fs.Bool("insecure", false, "allow listening on a non-loopback address without API keys (e.g. inside a private Docker network)"),
	}
}

func (f listenFlags) keysFile() string {
	if *f.keys != "" {
		return *f.keys
	}
	return os.Getenv("TENACITY_AUTH_KEYS")
}

// isLoopback reports whether addr only accepts local connections.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// serve listens on f.addr and serves h until ctx is done, adding API-key
// checks and TLS as configured. It refuses to expose an unauthenticated
// server beyond loopback unless -insecure is given.
func serve(ctx context.Context, log *slog.Logger, f listenFlags, h http.Handler, where []any) error {
	auth := "off"
	if path := f.keysFile(); path != "" {
		keys, err := server.LoadKeys(path)
		if err != nil {
			return fmt.Errorf("-auth-keys: %w", err)
		}
		h = server.RequireKeys(h, keys)
		auth = fmt.Sprintf("%d keys", len(keys))
	} else if !isLoopback(*f.addr) && !*f.insecure {
		return fmt.Errorf("refusing to listen on %s without API keys: pass -auth-keys FILE (see `tenacity keygen`), "+
			"listen on 127.0.0.1, or pass -insecure if the network is private", *f.addr)
	}
	if (*f.tlsCert == "") != (*f.tlsKey == "") {
		return errors.New("-tls-cert and -tls-key go together")
	}
	ln, err := net.Listen("tcp", *f.addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	scheme := "http"
	if *f.tlsCert != "" {
		cert, err := tls.LoadX509KeyPair(*f.tlsCert, *f.tlsKey)
		if err != nil {
			ln.Close()
			return fmt.Errorf("TLS: %w", err)
		}
		srv.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		ln = tls.NewListener(ln, srv.TLSConfig)
		scheme = "https"
	}
	go func() {
		<-ctx.Done()
		shCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(shCtx)
	}()
	log.Info("tenacity server listening", append([]any{"url", scheme + "://" + ln.Addr().String(), "auth", auth}, where...)...)
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func runKeygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ExitOnError)
	name := fs.String("name", "", "a name for the key, shown in errors and logs (required)")
	role := fs.String("role", "client", "client (start, signal, read), worker (tasks, read) or admin (everything)")
	_ = fs.Parse(args)
	key, line, err := server.NewKey(*name, server.Role(*role))
	if err != nil {
		return err
	}
	// The key goes to stdout alone so it can be captured without the hint.
	fmt.Fprintln(os.Stderr, "# Add this line to the server's keys file (it holds only the hash):")
	fmt.Fprintln(os.Stderr, line)
	fmt.Fprintln(os.Stderr, "# Give the key below to the client as $TENACITY_API_KEY. It is not shown again.")
	fmt.Println(key)
	return nil
}
