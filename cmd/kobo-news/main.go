package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/demf/kobo-news/internal/config"
	"github.com/demf/kobo-news/internal/digest"
	"github.com/demf/kobo-news/internal/proxy"
	"github.com/demf/kobo-news/internal/sync"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: kobo-news <command>\n\n")
		fmt.Fprintf(os.Stderr, "Commands:\n")
		fmt.Fprintf(os.Stderr, "  serve    Start RSS proxy server (:8081)\n")
		fmt.Fprintf(os.Stderr, "  sync     Download feeds, generate EPUBs, push to Kobo\n")
		fmt.Fprintf(os.Stderr, "  digest   Fetch feeds and generate digest markdown + articles.jsonl\n")
		fmt.Fprintf(os.Stderr, "  send     Read digest checkboxes, send selected articles to Kobo\n")
		os.Exit(1)
	}

	// Find config file
	cfgPath := findConfig()
	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("Loading config %s: %v", cfgPath, err)
	}

	switch os.Args[1] {
	case "serve":
		cmdServe(cfg)
	case "sync":
		cmdSync(cfg)
	case "digest":
		cmdDigest(cfg)
	case "send":
		cmdSend(cfg)
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n", os.Args[1])
		os.Exit(1)
	}
}

func findConfig() string {
	// Check next to binary
	exe, _ := os.Executable()
	dir := filepath.Dir(exe)
	candidates := []string{
		filepath.Join(dir, "feeds.yaml"),
		"feeds.yaml",
		filepath.Join(os.Getenv("HOME"), "kobo-news", "feeds.yaml"),
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c
		}
	}
	log.Fatal("feeds.yaml not found")
	return ""
}

func cmdServe(cfg *config.Config) {
	syncer := sync.New(cfg)
	syncCmd := func() {
		ctx := context.Background()
		if err := syncer.Run(ctx); err != nil {
			log.Printf("Sync error: %v", err)
		}
	}

	srv := proxy.New(cfg, syncCmd)
	addr := fmt.Sprintf(":%d", cfg.Proxy.Port)

	httpServer := &http.Server{
		Addr:    addr,
		Handler: srv,
	}

	// Graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down...")
		httpServer.Close()
	}()

	log.Printf("Full-text RSS proxy running on %s", addr)
	if err := httpServer.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("Server error: %v", err)
	}
}

func cmdSync(cfg *config.Config) {
	syncer := sync.New(cfg)
	ctx := context.Background()
	if err := syncer.Run(ctx); err != nil {
		log.Fatalf("Sync error: %v", err)
	}
}

func cmdDigest(cfg *config.Config) {
	d := digest.New(cfg)
	ctx := context.Background()
	if err := d.Run(ctx); err != nil {
		log.Fatalf("Digest error: %v", err)
	}
}

func cmdSend(cfg *config.Config) {
	if len(os.Args) < 3 {
		// Default to latest digest
		cacheDir := cfg.Sync.CacheDir
		path := filepath.Join(cacheDir, "latest-digest.md")
		if _, err := os.Stat(path); err != nil {
			fmt.Fprintf(os.Stderr, "Usage: kobo-news send <digest.md>\n")
			fmt.Fprintf(os.Stderr, "No latest-digest.md found. Run 'kobo-news digest' first.\n")
			os.Exit(1)
		}
		os.Args = append(os.Args, path)
	}

	d := digest.New(cfg)
	ctx := context.Background()
	if err := d.Send(ctx, os.Args[2]); err != nil {
		log.Fatalf("Send error: %v", err)
	}
}
