package epubgen

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/bmaupin/go-epub"

	"github.com/demf/kobo-news/internal/feed"
)

var srcRe = regexp.MustCompile(`src=["']([^"']+)["']`)

func Generate(title, author string, articles []feed.Article, outPath string, embedImages bool) error {
	e := epub.NewEpub(title)
	e.SetAuthor(author)
	e.SetLang("en")

	for i, art := range articles {
		content := art.FullContent
		if content == "" {
			content = art.Content
		}
		if content == "" {
			content = "<p>No content.</p>"
		}

		if embedImages {
			content = embedImagesInContent(e, content, i)
		}

		body := fmt.Sprintf(`<h1>%s</h1>
<p><small>%s</small></p>
%s`, art.Title, art.Published, content)

		_, err := e.AddSection(body, art.Title, fmt.Sprintf("article%03d", i), "")
		if err != nil {
			return fmt.Errorf("adding section %d: %w", i, err)
		}
	}

	return e.Write(outPath)
}

func embedImagesInContent(e *epub.Epub, html string, articleIdx int) string {
	imgCount := 0
	maxImages := 8
	seen := make(map[string]string)

	result := srcRe.ReplaceAllStringFunc(html, func(match string) string {
		if imgCount >= maxImages {
			return match
		}

		sub := srcRe.FindStringSubmatch(match)
		if len(sub) < 2 {
			return match
		}
		url := sub[1]

		if strings.HasPrefix(url, "data:") {
			return match
		}
		if !strings.HasPrefix(url, "http") {
			return match
		}

		if localPath, ok := seen[url]; ok {
			return fmt.Sprintf(`src="%s"`, localPath)
		}

		localPath, err := downloadAndAddImage(e, url, articleIdx, imgCount)
		if err != nil {
			return ""
		}
		seen[url] = localPath
		imgCount++
		return fmt.Sprintf(`src="%s"`, localPath)
	})

	return result
}

func downloadAndAddImage(e *epub.Epub, url string, articleIdx, imgIdx int) (string, error) {
	client := &http.Client{Timeout: 8 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if len(data) < 200 {
		return "", fmt.Errorf("image too small")
	}

	ct := resp.Header.Get("Content-Type")
	ext := ".jpg"
	switch {
	case strings.Contains(ct, "png"):
		ext = ".png"
	case strings.Contains(ct, "gif"):
		ext = ".gif"
	case strings.Contains(ct, "webp"):
		ext = ".webp"
	}

	filename := fmt.Sprintf("a%dimg%03d%s", articleIdx, imgIdx, ext)
	imgPath, err := e.AddImage(url, filename)
	if err != nil {
		return "", err
	}

	return imgPath, nil
}
