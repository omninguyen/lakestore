// Command s3api is the S3 gateway: it speaks the S3 REST API to clients and
// acts as the control plane in front of the storage servers.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8333", "address to serve the S3 API on")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Restore default signal handling once shutdown starts, so that a second
	// signal stops the process without waiting for requests to finish.
	context.AfterFunc(ctx, stop)

	if err := run(ctx, log, *addr); err != nil {
		log.Error("s3api stopped", "error", err)
		os.Exit(1)
	}
}
