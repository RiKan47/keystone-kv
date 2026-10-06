package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/RiKan47/keystone-kv/internal/server"
	"github.com/RiKan47/keystone-kv/internal/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:6380", "TCP listen address")
	snapshot := flag.String("snapshot", "", "optional snapshot file to load/save")
	interval := flag.Duration("snapshot-interval", 30*time.Second, "periodic save interval; 0 disables periodic saves")
	flag.Parse()
	if *interval < 0 {
		return errors.New("snapshot interval cannot be negative")
	}
	s := store.New()
	if *snapshot != "" {
		if err := s.Load(*snapshot); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if *snapshot == "" || *interval == 0 {
			return
		}
		ticker := time.NewTicker(*interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.Save(*snapshot); err != nil {
					log.Printf("periodic snapshot failed: %v", err)
				}
			}
		}
	}()
	log.Printf("Keystone listening on %s", listener.Addr())
	err = server.NewWithSnapshot(s, *snapshot).Serve(ctx, listener)
	stop()
	<-done
	if err != nil {
		return err
	}
	if *snapshot != "" {
		if err := s.Save(*snapshot); err != nil {
			return err
		}
	}
	log.Print("Keystone stopped")
	return nil
}
