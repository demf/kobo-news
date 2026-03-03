package proxy

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/demf/kobo-news/internal/article"
	"github.com/demf/kobo-news/internal/config"
	"github.com/demf/kobo-news/internal/feed"
)

type cacheEntry struct {
	data    string
	created time.Time
}

type Server struct {
	cfg      *config.Config
	cache    map[string]cacheEntry
	mu       sync.RWMutex
	cacheDir string
	syncCmd  func() // callback to trigger sync
}

func New(cfg *config.Config, syncCmd func()) *Server {
	cacheDir := filepath.Join(cfg.Sync.CacheDir, "proxy-cache")
	os.MkdirAll(cacheDir, 0755)
	return &Server{
		cfg:      cfg,
		cache:    make(map[string]cacheEntry),
		cacheDir: cacheDir,
		syncCmd:  syncCmd,
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/rss":
		s.handleRSS(w, r)
	case "/sync":
		s.handleSync(w, r)
	case "/status":
		s.handleStatus(w, r)
	default:
		http.Error(w, "Usage: /rss?url=FEED_URL | /sync | /status", http.StatusBadRequest)
	}
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	if s.syncCmd != nil {
		go s.syncCmd()
	}
	w.Header().Set("Content-Type", "text/plain")
	fmt.Fprint(w, "News sync started")
	log.Println("News sync triggered via HTTP")
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	statusFile := filepath.Join(s.cfg.Sync.CacheDir, "status.json")
	data, err := os.ReadFile(statusFile)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"error": "No sync has run yet"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (s *Server) handleRSS(w http.ResponseWriter, r *http.Request) {
	feedURL := r.URL.Query().Get("url")
	if feedURL == "" {
		http.Error(w, "Usage: /rss?url=FEED_URL", http.StatusBadRequest)
		return
	}

	log.Printf("Processing feed: %s", feedURL)

	// Check cache
	cacheKey := fmt.Sprintf("%x", md5.Sum([]byte(feedURL)))
	s.mu.RLock()
	entry, ok := s.cache[cacheKey]
	s.mu.RUnlock()

	if ok && time.Since(entry.created) < s.cfg.Proxy.CacheTTL {
		log.Printf("Cache hit: %s", feedURL)
		w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
		fmt.Fprint(w, entry.data)
		return
	}

	// Fetch and process
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()

	articles, err := feed.Fetch(ctx, feedURL, s.cfg.Proxy.MaxArticles, s.cfg.Sync.Timeout)
	if err != nil {
		http.Error(w, fmt.Sprintf("Error fetching feed: %v", err), http.StatusInternalServerError)
		return
	}

	// Fetch full text for each article
	type result struct {
		idx  int
		html string
	}
	results := make(chan result, len(articles))
	var wg sync.WaitGroup

	for i, art := range articles {
		if art.Link == "" {
			continue
		}
		wg.Add(1)
		go func(idx int, link string) {
			defer wg.Done()
			html, err := article.FetchFullText(ctx, link, s.cfg.Proxy.MaxChars, s.cfg.Sync.Timeout)
			if err != nil {
				log.Printf("  Error fetching %s: %v", link, err)
				return
			}
			results <- result{idx: idx, html: html}
		}(i, art.Link)
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	fullTexts := make(map[int]string)
	for r := range results {
		fullTexts[r.idx] = r.html
	}

	// Build RSS XML with full text
	rssXML := buildRSSXML(feedURL, articles, fullTexts)

	// Cache
	s.mu.Lock()
	s.cache[cacheKey] = cacheEntry{data: rssXML, created: time.Now()}
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
	fmt.Fprint(w, rssXML)
}

func buildRSSXML(feedURL string, articles []feed.Article, fullTexts map[int]string) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
	b.WriteString("\n<rss version=\"2.0\">\n<channel>\n")
	b.WriteString(fmt.Sprintf("  <title>Full-Text Feed</title>\n"))
	b.WriteString(fmt.Sprintf("  <link>%s</link>\n", xmlEscape(feedURL)))

	for i, art := range articles {
		content := art.Content
		if ft, ok := fullTexts[i]; ok && ft != "" {
			content = ft
		}
		b.WriteString("  <item>\n")
		b.WriteString(fmt.Sprintf("    <title>%s</title>\n", xmlEscape(art.Title)))
		if art.Link != "" {
			b.WriteString(fmt.Sprintf("    <link>%s</link>\n", xmlEscape(art.Link)))
		}
		b.WriteString(fmt.Sprintf("    <description><![CDATA[%s]]></description>\n", content))
		b.WriteString("  </item>\n")
	}

	b.WriteString("</channel>\n</rss>")
	return b.String()
}

func xmlEscape(s string) string {
	s = strings.ReplaceAll(s, "&", "&amp;")
	s = strings.ReplaceAll(s, "<", "&lt;")
	s = strings.ReplaceAll(s, ">", "&gt;")
	s = strings.ReplaceAll(s, "\"", "&quot;")
	return url.PathEscape(s)
}
