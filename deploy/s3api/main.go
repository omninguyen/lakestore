// Command s3api runs the S3 gateway for development and tests.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/omninguyen/lakestore/lake/s3api"
	_ "github.com/omninguyen/lakestore/lake/s3api/leveldb"
)

func main() {
	var opts s3api.Options
	flag.StringVar(&opts.Addr, "addr", "127.0.0.1:8333", "address to serve the S3 API on")
	flag.StringVar(&opts.ConfigPath, "config", "", "path to the identity file; without it, requests are not authenticated and only loopback addresses are allowed")
	flag.StringVar(&opts.Region, "region", "us-east-1", "region that clients must sign requests for")
	flag.StringVar(&opts.AccountID, "account", "000000000000", "ID of the account that owns the table buckets, 12 digits")
	flag.StringVar(&opts.MetadataPath, "metadata", "deploy/s3api/metadata.json", "path to the metadata configuration")
	flag.StringVar(&opts.Master, "master", "127.0.0.1:9333", "address of the SeaweedFS master")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Restore default signal handling once shutdown starts, so that a second
	// signal stops the process without waiting for requests to finish.
	context.AfterFunc(ctx, stop)

	if err := s3api.Run(ctx, log, opts); err != nil {
		log.Error("s3api stopped", "error", err)
		os.Exit(1)
	}
}
