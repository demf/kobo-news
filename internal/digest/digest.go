package digest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	osexec "os/exec"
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

// ArticleMeta is the metadata stored in articles.jsonl.
type ArticleMeta struct {
	Title       string `json:"title"`
	URL         string `json:"url"`
	Feed        string `json:"feed"`
	Published   string `json:"published"`
	ReadingMins int    `json:"reading_mins"`
	Summary     string `json:"summary"`
	FullContent string `json:"full_content,omitempty"`
	Date        string `json:"date"` // digest date YYYY-MM-DD
}

type Digester struct {
	cfg *config.Config
}

func New(cfg *config.Config) *Digester {
	return &Digester{cfg: cfg}
}

// estimateReadingTime returns estimated reading time in minutes.
func estimateReadingTime(content string) int {
	// Strip HTML tags, count words
	re := regexp.MustCompile(`<[^>]+>`)
	text := re.ReplaceAllString(content, " ")
	words := len(strings.Fields(text))
	mins := words / 200 // ~200 wpm average
	if mins < 1 {
		mins = 1
	}
	return mins
}

// extractSummary returns first ~200 chars of text content.
func extractSummary(content string) string {
	re := regexp.MustCompile(`<[^>]+>`)
	text := re.ReplaceAllString(content, " ")
	text = strings.Join(strings.Fields(text), " ")
	if len(text) > 200 {
		text = text[:200] + "…"
	}
	return text
}

// Run generates the digest markdown and articles.jsonl.
func (d *Digester) Run(ctx context.Context) error {
	today := time.Now().Format("2006-01-02")
	log.Printf("=== News Digest %s ===", today)

	os.MkdirAll(d.cfg.Sync.CacheDir, 0755)

	var allArticles []ArticleMeta
	var mu gosync.Mutex

	for _, f := range d.cfg.Feeds {
		articles, err := feed.Fetch(ctx, f.URL, d.cfg.Sync.MaxArticles, d.cfg.Sync.Timeout)
		if err != nil {
			log.Printf("  ERROR fetching %s: %v", f.Name, err)
			continue
		}

		log.Printf("  [%s] %d articles", f.Name, len(articles))

		// Fetch summaries in parallel if full_article
		if f.FullArticle {
			var wg gosync.WaitGroup
			sem := make(chan struct{}, d.cfg.Sync.Workers)
			for i := range articles {
				if articles[i].Link == "" {
					continue
				}
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()
					html, err := article.FetchWithRetry(ctx, articles[idx].Link,
						d.cfg.Sync.MaxChars, d.cfg.Sync.Timeout, 2)
					if err != nil {
						return
					}
					mu.Lock()
					articles[idx].FullContent = html
					mu.Unlock()
				}(i)
			}
			wg.Wait()
		}

		for _, art := range articles {
			content := art.FullContent
			if content == "" {
				content = art.Content
			}

			meta := ArticleMeta{
				Title:       art.Title,
				URL:         art.Link,
				Feed:        f.Name,
				Published:   art.Published,
				ReadingMins: estimateReadingTime(content),
				Summary:     extractSummary(content),
				FullContent: art.FullContent,
				Date:        today,
			}
			allArticles = append(allArticles, meta)
		}
	}

	if len(allArticles) == 0 {
		log.Println("No articles found.")
		return nil
	}

	// Write articles.jsonl
	jsonlPath := filepath.Join(d.cfg.Sync.CacheDir, "articles.jsonl")
	if err := appendJSONL(jsonlPath, allArticles); err != nil {
		return fmt.Errorf("writing articles.jsonl: %w", err)
	}
	log.Printf("  Wrote %d articles to articles.jsonl", len(allArticles))

	// Generate digest markdown
	digestPath := filepath.Join(d.cfg.Sync.CacheDir, fmt.Sprintf("digest-%s.md", today))
	if err := writeDigestMarkdown(digestPath, today, allArticles); err != nil {
		return fmt.Errorf("writing digest: %w", err)
	}
	log.Printf("  Digest: %s", digestPath)

	// Also write to obsidian vault if syncthing syncs the cache dir
	// The Pi syncs ~/obsidian-vault/ so we write to a known location
	vaultDigest := filepath.Join(d.cfg.Sync.CacheDir, "latest-digest.md")
	writeDigestMarkdown(vaultDigest, today, allArticles)

	log.Printf("\n=== Digest complete: %d articles from %d feeds ===",
		len(allArticles), len(d.cfg.Feeds))
	return nil
}

func writeDigestMarkdown(path, date string, articles []ArticleMeta) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("---\ntags:\n  - digest\ndate: %s\n---\n\n", date))
	sb.WriteString(fmt.Sprintf("## News %s\n\n", date))

	// Group by feed
	feeds := make(map[string][]ArticleMeta)
	var order []string
	for _, a := range articles {
		if _, seen := feeds[a.Feed]; !seen {
			order = append(order, a.Feed)
		}
		feeds[a.Feed] = append(feeds[a.Feed], a)
	}

	for _, feedName := range order {
		sb.WriteString(fmt.Sprintf("### %s\n", feedName))
		for _, a := range feeds[feedName] {
			sb.WriteString(fmt.Sprintf("- [ ] [%s](%s) — %d min\n",
				a.Title, a.URL, a.ReadingMins))
		}
		sb.WriteString("\n")
	}

	return os.WriteFile(path, []byte(sb.String()), 0644)
}

func appendJSONL(path string, articles []ArticleMeta) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	for _, a := range articles {
		// Don't store full_content in JSONL to keep it manageable
		meta := a
		meta.FullContent = ""
		if err := enc.Encode(meta); err != nil {
			return err
		}
	}
	return nil
}

// Send reads a digest markdown file, finds checked articles, generates EPUBs,
// and SCPs them to Kobo.
func (d *Digester) Send(ctx context.Context, digestPath string) error {
	log.Printf("=== Sending selected articles ===")

	// Read digest and find checked items
	selected, err := parseCheckedArticles(digestPath)
	if err != nil {
		return fmt.Errorf("parsing digest: %w", err)
	}

	if len(selected) == 0 {
		log.Println("No articles selected (mark checkboxes with [x]).")
		return nil
	}

	log.Printf("  %d articles selected", len(selected))

	// Load articles.jsonl to get metadata
	jsonlPath := filepath.Join(d.cfg.Sync.CacheDir, "articles.jsonl")
	allMeta, err := loadJSONL(jsonlPath)
	if err != nil {
		return fmt.Errorf("loading articles.jsonl: %w", err)
	}

	// Match selected to metadata
	var toSend []ArticleMeta
	for _, sel := range selected {
		for _, meta := range allMeta {
			if meta.Title == sel.title || meta.URL == sel.url {
				toSend = append(toSend, meta)
				break
			}
		}
	}

	if len(toSend) == 0 {
		log.Println("No matching articles found in articles.jsonl.")
		return nil
	}

	// Fetch full content and generate EPUBs
	syncer := &epubSender{cfg: d.cfg}
	sent := 0
	for _, meta := range toSend {
		log.Printf("  Processing: %s", meta.Title)

		// Fetch full content
		content, err := article.FetchWithRetry(ctx, meta.URL,
			d.cfg.Sync.MaxChars, d.cfg.Sync.Timeout, 3)
		if err != nil {
			log.Printf("    WARN: Could not fetch full text: %v", err)
			content = fmt.Sprintf("<p>%s</p>", meta.Summary)
		}

		art := feed.Article{
			Title:       meta.Title,
			Link:        meta.URL,
			FullContent: content,
			Published:   meta.Published,
		}

		// Generate EPUB
		dateStr := time.Now().Format("06-01-02")
		safe := safeFilename(meta.Title, 60)
		filename := fmt.Sprintf("%s_%s.epub", dateStr, safe)
		feedDir := filepath.Join(d.cfg.Sync.CacheDir, meta.Feed)
		os.MkdirAll(feedDir, 0755)
		localPath := filepath.Join(feedDir, filename)

		if err := epubgen.Generate(art.Title, meta.Feed, []feed.Article{art}, localPath, true); err != nil {
			log.Printf("    FAIL epub: %v", err)
			continue
		}

		if syncer.copyToKobo(localPath, meta.Feed, filename) {
			log.Printf("    OK: sent to Kobo")
			sent++
		} else {
			log.Printf("    FAIL: could not copy to Kobo")
		}
	}

	log.Printf("\n=== Done: %d/%d articles sent to Kobo ===", sent, len(toSend))
	return nil
}

type selectedArticle struct {
	title string
	url   string
}

func parseCheckedArticles(path string) ([]selectedArticle, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	re := regexp.MustCompile(`^\s*-\s*\[x\]\s*\[(.+?)\]\((.+?)\)`)
	var selected []selectedArticle

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		m := re.FindStringSubmatch(line)
		if m != nil {
			selected = append(selected, selectedArticle{
				title: m[1],
				url:   m[2],
			})
		}
	}

	return selected, scanner.Err()
}

func loadJSONL(path string) ([]ArticleMeta, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var articles []ArticleMeta
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)
	for scanner.Scan() {
		var meta ArticleMeta
		if err := json.Unmarshal(scanner.Bytes(), &meta); err != nil {
			continue
		}
		articles = append(articles, meta)
	}

	return articles, scanner.Err()
}

var unsafeChars = regexp.MustCompile(`[<>:"/\\|?*]`)
var multiSpace = regexp.MustCompile(`\s+`)

func safeFilename(title string, maxLen int) string {
	title = unsafeChars.ReplaceAllString(title, "")
	title = multiSpace.ReplaceAllString(title, " ")
	title = strings.TrimSpace(title)
	if len(title) > maxLen {
		title = title[:maxLen]
	}
	return title
}

// epubSender handles SCP to Kobo.
type epubSender struct {
	cfg *config.Config
}

func (s *epubSender) copyToKobo(localPath, folder, filename string) bool {
	remote := fmt.Sprintf("%s/%s/%s", s.cfg.Kobo.NewsDir, folder, filename)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	runCmd(ctx1, "ssh", "-p", s.cfg.Kobo.Port, s.cfg.Kobo.Host,
		fmt.Sprintf("mkdir -p '%s/%s'", s.cfg.Kobo.NewsDir, folder))

	ctx2, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel2()
	return runCmd(ctx2, "scp", "-P", s.cfg.Kobo.Port,
		localPath, fmt.Sprintf("%s:%s", s.cfg.Kobo.Host, remote)) == nil
}

func runCmd(ctx context.Context, name string, args ...string) error {
	cmd := osexec.CommandContext(ctx, name, args...)
	return cmd.Run()
}
