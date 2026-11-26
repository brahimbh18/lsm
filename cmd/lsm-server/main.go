package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"lsm/internal/engine"
	"lsm/internal/server"
)

func main() {
	addr := flag.String("addr", ":6380", "RESP2 server listen address")
	dataDir := flag.String("data-dir", "./data", "database data directory")
	walSync := flag.String("wal-sync", "always", "WAL sync policy: always, everysec, or never")
	walSyncInterval := flag.Duration("wal-sync-interval", time.Second, "WAL sync interval for everysec")
	tlsCert := flag.String("tls-cert", "", "serve TLS with this certificate (PEM), with --tls-key")
	tlsKey := flag.String("tls-key", "", "private key (PEM) of --tls-cert")
	password := flag.String("requirepass", "", "password clients must give with AUTH (default: $LSM_PASSWORD)")
	flag.Parse()
	if *password == "" {
		*password = os.Getenv("LSM_PASSWORD")
	}
	syncPolicy, err := engine.ParseSyncPolicy(*walSync)
	if err != nil {
		log.Fatal(err)
	}

	var debugLogger engine.DebugLogger
	var debugLevel int
	if value := os.Getenv("LSM_DEBUG"); value != "" {
		if level, err := strconv.Atoi(value); err == nil && level > 0 {
			debugLogger, debugLevel = log.Default(), level
		}
	}

	db, err := engine.Open(engine.Options{
		DataDir:    envOrDefault("DATA_DIR", *dataDir),
		SyncPolicy: syncPolicy, SyncInterval: *walSyncInterval,
		DebugLogger: debugLogger, DebugLevel: debugLevel,
	})
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Printf("error closing database: %v", err)
		}
	}()

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", *addr, err)
	}
	if *tlsCert != "" || *tlsKey != "" {
		cert, err := tls.LoadX509KeyPair(*tlsCert, *tlsKey)
		if err != nil {
			log.Fatalf("TLS: %v", err)
		}
		listener = tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}})
	} else if *password != "" {
		log.Printf("warning: a password without TLS travels in plain text")
	}
	config := server.DefaultConfig
	config.Password = *password
	srv := server.New(db, config)

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)
	drained := make(chan struct{})
	go func() {
		<-shutdown
		// Finish in-flight commands (up to 10 s) before the deferred Close.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		close(drained)
	}()

	log.Printf("LSM RESP2 server listening on %s", *addr)
	log.Printf("data directory: %s", envOrDefault("DATA_DIR", *dataDir))
	log.Printf("wal sync policy=%s interval=%s", syncPolicy, *walSyncInterval)
	if err := srv.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Fatalf("server error: %v", err)
	}
	// Serve returns as soon as Shutdown closes the listener; the database
	// must stay open until the connections still running have finished.
	<-drained
}

func envOrDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
