package article

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	readability "github.com/go-shiori/go-readability"
)

var imgRe = regexp.MustCompile(`<img[^>]+src=["']([^"']+)["'][^>]*>`)

func FetchFullText(ctx context.Context, url string, maxChars int, timeout time.Duration) (string, error) {
	client := &http.Client{Timeout: timeout}

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}

	article, err := readability.FromReader(strings.NewReader(string(body)), nil)
	if err != nil {
		return "", fmt.Errorf("readability: %w", err)
	}

	html := article.Content
	if html == "" {
		return "", fmt.Errorf("no content extracted")
	}

	// Extract article images from original HTML
	images := extractImages(string(body), 8)
	if len(images) > 0 {
		var imgHTML strings.Builder
		for _, src := range images {
			imgHTML.WriteString(fmt.Sprintf(`<p><img src="%s" /></p>`, src))
			imgHTML.WriteString("\n")
		}
		html += "\n" + imgHTML.String()
	}

	if len(html) > maxChars {
		html = html[:maxChars] + "<p>…</p>"
	}

	return html, nil
}

func extractImages(rawHTML string, maxImages int) []string {
	matches := imgRe.FindAllStringSubmatch(rawHTML, -1)

	seen := make(map[string]bool)
	var result []string
	for _, m := range matches {
		src := m[1]
		if seen[src] || !strings.HasPrefix(src, "http") {
			continue
		}
		lower := strings.ToLower(src)
		if strings.Contains(lower, ".svg") || strings.Contains(lower, "pixel") ||
			strings.Contains(lower, "stat") || strings.Contains(lower, "track") ||
			strings.Contains(lower, "1x1") {
			continue
		}
		seen[src] = true
		result = append(result, src)
		if len(result) >= maxImages {
			break
		}
	}
	return result
}

func FetchWithRetry(ctx context.Context, url string, maxChars int, timeout time.Duration, maxRetries int) (string, error) {
	backoff := 5 * time.Second
	if strings.Contains(url, "medium.com") {
		maxRetries = 5
		backoff = 15 * time.Second
	}

	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		text, err := FetchFullText(ctx, url, maxChars, timeout)
		if err == nil {
			return text, nil
		}
		lastErr = err
		if attempt < maxRetries-1 {
			wait := backoff * time.Duration(1<<uint(attempt))
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(wait):
			}
		}
	}
	return "", fmt.Errorf("after %d retries: %w", maxRetries, lastErr)
}
