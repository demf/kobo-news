package feed

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/mmcdole/gofeed"
)

type Article struct {
	Title       string
	Link        string
	Content     string // RSS content (summary or full)
	FullContent string // Full-text extracted content
	Published   string
}

var htmlTagRe = regexp.MustCompile(`<[^>]+>`)

func CleanTitle(s string) string {
	s = htmlTagRe.ReplaceAllString(s, "")
	return strings.TrimSpace(s)
}

func Fetch(ctx context.Context, feedURL string, maxArticles int, timeout time.Duration) ([]Article, error) {
	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			TLSClientConfig: nil,
		},
	}

	fp := gofeed.NewParser()
	fp.Client = client

	feed, err := fp.ParseURLWithContext(feedURL, ctx)
	if err != nil {
		return nil, fmt.Errorf("parsing feed %s: %w", feedURL, err)
	}

	var articles []Article
	for i, item := range feed.Items {
		if i >= maxArticles {
			break
		}

		content := item.Content
		if content == "" {
			content = item.Description
		}

		pub := ""
		if item.PublishedParsed != nil {
			pub = item.PublishedParsed.Format("2006-01-02")
		} else if item.UpdatedParsed != nil {
			pub = item.UpdatedParsed.Format("2006-01-02")
		}

		articles = append(articles, Article{
			Title:     CleanTitle(item.Title),
			Link:      item.Link,
			Content:   content,
			Published: pub,
		})
	}

	return articles, nil
}
