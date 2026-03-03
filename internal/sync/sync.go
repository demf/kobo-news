package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	gosync "sync"
	"time"

	"github.com/demf/kobo-news/internal/article"
	"github.com/demf/kobo-news/internal/config"
	"github.com/demf/kobo-news/internal/epubgen"
	"github.com/demf/kobo-news/internal/feed"
)

var unsafeChars = regexp.MustCompile(`[<>:"/\\|?*]`)
var multiSpace = regexp.MustCompile(`\s+`)

type Status struct {
	Date        string   `json:"date"`
	NewArticles int      `json:"new_articles"`
	TotalOnKobo int      `json:"total_on_kobo"`
	DiskMB      float64  `json:"disk_mb"`
	Success     bool     `json:"success"`
	Errors      []string `json:"errors"`
}

type Syncer struct {
	cfg *config.Config
}

func New(cfg *config.Config) *Syncer {
	return &Syncer{cfg: cfg}
}

func safeFilename(title string, maxLen int) string {
	title = unsafeChars.ReplaceAllString(title, "")
	title = multiSpace.ReplaceAllString(title, " ")
	title = strings.TrimSpace(title)
	if len(title) > maxLen {
		title = title[:maxLen]
	}
	return title
}

func (s *Syncer) Run(ctx context.Context) error {
	log.Printf("=== News Sync %s ===", time.Now().Format("2006-01-02 15:04"))
	os.MkdirAll(s.cfg.Sync.CacheDir, 0755)

	// Lock file
	lockFile := filepath.Join(s.cfg.Sync.CacheDir, ".lock")
	if err := acquireLock(lockFile); err != nil {
		log.Println("Another sync is already running, skipping.")
		return nil
	}
	defer os.Remove(lockFile)

	// Check Kobo reachability
	if !s.koboReachable() {
		log.Println("Kobo not reachable, skipping.")
		return nil
	}

	total := 0
	var errors []string

	for _, f := range s.cfg.Feeds {
		n, err := s.processFeed(ctx, f)
		if err != nil {
			errMsg := fmt.Sprintf("%s: %v", f.Name, err)
			errors = append(errors, errMsg)
			log.Printf("  ERROR on %s: %v", f.Name, err)
			continue
		}
		total += n
	}

	// Write status
	status := Status{
		Date:        time.Now().Format("2006-01-02 15:04"),
		NewArticles: total,
		TotalOnKobo: s.countKoboArticles(),
		DiskMB:      s.diskUsage(),
		Success:     len(errors) == 0,
		Errors:      errors,
	}
	s.writeStatus(status)

	log.Printf("\n=== Done: %d new articles copied to Kobo ===", total)
	return nil
}

func (s *Syncer) processFeed(ctx context.Context, f config.Feed) (int, error) {
	log.Printf("\n[%s]", f.Name)
	feedDir := filepath.Join(s.cfg.Sync.CacheDir, f.Name)
	os.MkdirAll(feedDir, 0755)

	articles, err := feed.Fetch(ctx, f.URL, s.cfg.Sync.MaxArticles, s.cfg.Sync.Timeout)
	if err != nil {
		return 0, err
	}
	log.Printf("  %d articles in feed", len(articles))

	// Get existing titles on Kobo
	existing := s.koboExisting(f.Name)

	// Filter new articles
	var newArticles []feed.Article
	for _, art := range articles {
		titleKey := safeFilename(art.Title, 60)
		if existing[titleKey] {
			log.Printf("  SKIP (exists): %.50s", art.Title)
		} else {
			newArticles = append(newArticles, art)
		}
	}

	if len(newArticles) == 0 {
		log.Printf("  All articles already on Kobo")
		return 0, nil
	}
	log.Printf("  %d new articles to fetch", len(newArticles))

	// Fetch full content in parallel for new articles only
	if f.FullArticle {
		type result struct {
			idx  int
			html string
		}
		results := make(chan result, len(newArticles))
		var wg gosync.WaitGroup
		sem := make(chan struct{}, s.cfg.Sync.Workers)

		for i, art := range newArticles {
			if art.Link == "" {
				continue
			}
			wg.Add(1)
			go func(idx int, link string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				html, err := article.FetchWithRetry(ctx, link, s.cfg.Sync.MaxChars, s.cfg.Sync.Timeout, 3)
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

		for r := range results {
			newArticles[r.idx].FullContent = r.html
		}
	}

	// Generate EPUBs and copy to Kobo
	newCount := 0
	dateStr := time.Now().Format("06-01-02")

	for _, art := range newArticles {
		titleKey := safeFilename(art.Title, 60)
		filename := fmt.Sprintf("%s_%s.epub", dateStr, titleKey)
		localPath := filepath.Join(feedDir, filename)

		if err := epubgen.Generate(art.Title, f.Name, []feed.Article{art}, localPath, f.FullArticle); err != nil {
			log.Printf("  FAIL epub: %.50s: %v", art.Title, err)
			continue
		}

		if s.copyToKobo(localPath, f.Name, filename) {
			log.Printf("  OK: %.50s", art.Title)
			newCount++
		} else {
			log.Printf("  FAIL copy: %.50s", art.Title)
		}
	}

	return newCount, nil
}

func (s *Syncer) koboReachable() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ssh", "-p", s.cfg.Kobo.Port,
		"-o", "ConnectTimeout=5", s.cfg.Kobo.Host, "echo")
	return cmd.Run() == nil
}

func (s *Syncer) koboExisting(folder string) map[string]bool {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ssh", "-p", s.cfg.Kobo.Port,
		s.cfg.Kobo.Host,
		fmt.Sprintf("ls %s/%s/ 2>/dev/null", s.cfg.Kobo.NewsDir, folder))
	out, err := cmd.Output()
	if err != nil {
		return nil
	}

	titles := make(map[string]bool)
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// Strip YY-MM-DD_ prefix
		parts := strings.SplitN(line, "_", 2)
		if len(parts) == 2 {
			titles[strings.TrimSuffix(parts[1], ".epub")] = true
		} else {
			titles[strings.TrimSuffix(line, ".epub")] = true
		}
	}
	return titles
}

func (s *Syncer) copyToKobo(localPath, folder, filename string) bool {
	remote := fmt.Sprintf("%s/%s/%s", s.cfg.Kobo.NewsDir, folder, filename)

	// mkdir
	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	exec.CommandContext(ctx1, "ssh", "-p", s.cfg.Kobo.Port,
		s.cfg.Kobo.Host,
		fmt.Sprintf("mkdir -p '%s/%s'", s.cfg.Kobo.NewsDir, folder)).Run()

	// scp
	ctx2, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel2()
	cmd := exec.CommandContext(ctx2, "scp", "-P", s.cfg.Kobo.Port,
		localPath, fmt.Sprintf("%s:%s", s.cfg.Kobo.Host, remote))
	return cmd.Run() == nil
}

func (s *Syncer) countKoboArticles() int {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ssh", "-p", s.cfg.Kobo.Port,
		s.cfg.Kobo.Host,
		fmt.Sprintf("find %s -name '*.epub' | wc -l", s.cfg.Kobo.NewsDir))
	out, err := cmd.Output()
	if err != nil {
		return -1
	}
	var n int
	fmt.Sscanf(strings.TrimSpace(string(out)), "%d", &n)
	return n
}

func (s *Syncer) diskUsage() float64 {
	var total int64
	filepath.Walk(s.cfg.Sync.CacheDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() && strings.HasSuffix(info.Name(), ".epub") {
			total += info.Size()
		}
		return nil
	})
	return float64(total) / 1024 / 1024
}

func (s *Syncer) writeStatus(status Status) {
	data, _ := json.Marshal(status)
	os.WriteFile(filepath.Join(s.cfg.Sync.CacheDir, "status.json"), data, 0644)
}

func acquireLock(path string) error {
	data, err := os.ReadFile(path)
	if err == nil {
		var pid int
		fmt.Sscanf(string(data), "%d", &pid)
		// Check if process is alive
		if proc, err := os.FindProcess(pid); err == nil {
			if err := proc.Signal(os.Signal(nil)); err == nil {
				return fmt.Errorf("process %d is still running", pid)
			}
		}
	}
	return os.WriteFile(path, []byte(fmt.Sprintf("%d", os.Getpid())), 0644)
}
