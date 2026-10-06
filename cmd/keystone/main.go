package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RiKan47/keystone-kv/internal/replication"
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
	replicationAddr := flag.String("replication-addr", "", "optional private replication listen address")
	follow := flag.String("follow", "", "upstream replication address; makes client writes read-only")
	flag.Parse()
	if *interval < 0 {
		return errors.New("snapshot interval cannot be negative")
	}
	if *follow != "" && *replicationAddr != "" {
		return errors.New("a follower cannot also serve replication")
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
	defer listener.Close()
	var replicationListener net.Listener
	if *replicationAddr != "" {
		replicationListener, err = net.Listen("tcp", *replicationAddr)
		if err != nil {
			return err
		}
		defer replicationListener.Close()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var workers sync.WaitGroup
	workerErrors := make(chan error, 1)
	var follower *replication.Follower
	if *follow != "" {
		follower = &replication.Follower{Store: s}
		workers.Add(1)
		go func() { defer workers.Done(); follower.Run(ctx, *follow) }()
	}
	if replicationListener != nil {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := (&replication.Leader{Store: s}).Serve(ctx, replicationListener); err != nil {
				workerErrors <- err
				stop()
			}
		}()
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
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
	status := func() any {
		if follower != nil {
			return struct {
				Role string `json:"role"`
				replication.Status
			}{Role: "follower", Status: follower.Status()}
		}
		if replicationListener != nil {
			return map[string]any{"role": "leader", "sequence": s.Sequence(), "replication_address": replicationListener.Addr().String()}
		}
		return map[string]any{"role": "standalone", "sequence": s.Sequence()}
	}
	log.Printf("Keystone listening on %s", listener.Addr())
	err = server.NewConfigured(s, *snapshot, *follow != "", status).Serve(ctx, listener)
	stop()
	workers.Wait()
	select {
	case workerErr := <-workerErrors:
		return workerErr
	default:
	}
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
