package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/RiKan47/keystone-kv/internal/server"
	"github.com/RiKan47/keystone-kv/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "TCP listen address")
	flag.Parse()
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("Keystone listening on %s", listener.Addr())
	if err := server.New(store.New()).Serve(ctx, listener); err != nil {
		log.Fatal(err)
	}
	log.Print("Keystone stopped")
}
