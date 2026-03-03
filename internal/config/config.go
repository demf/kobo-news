package config

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Feed struct {
	URL         string `yaml:"url"`
	Name        string `yaml:"name"`
	FullArticle bool   `yaml:"full_article"`
}

type KoboConfig struct {
	Host    string `yaml:"host"`
	Port    string `yaml:"port"`
	NewsDir string `yaml:"news_dir"`
}

type ProxyConfig struct {
	Port        int           `yaml:"port"`
	CacheTTL    time.Duration `yaml:"cache_ttl"`
	MaxArticles int           `yaml:"max_articles"`
	MaxChars    int           `yaml:"max_chars"`
}

type SyncConfig struct {
	MaxArticles int           `yaml:"max_articles"`
	MaxChars    int           `yaml:"max_chars"`
	Timeout     time.Duration `yaml:"timeout"`
	Workers     int           `yaml:"workers"`
	CacheDir    string        `yaml:"cache_dir"`
}

type Config struct {
	Kobo  KoboConfig  `yaml:"kobo"`
	Proxy ProxyConfig `yaml:"proxy"`
	Sync  SyncConfig  `yaml:"sync"`
	Feeds []Feed      `yaml:"feeds"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	// Expand ~ in cache dir
	if strings.HasPrefix(cfg.Sync.CacheDir, "~") {
		home, _ := os.UserHomeDir()
		cfg.Sync.CacheDir = filepath.Join(home, cfg.Sync.CacheDir[1:])
	}

	// Defaults
	if cfg.Kobo.Port == "" {
		cfg.Kobo.Port = "2222"
	}
	if cfg.Proxy.Port == 0 {
		cfg.Proxy.Port = 8081
	}
	if cfg.Proxy.CacheTTL == 0 {
		cfg.Proxy.CacheTTL = 30 * time.Minute
	}
	if cfg.Proxy.MaxArticles == 0 {
		cfg.Proxy.MaxArticles = 5
	}
	if cfg.Proxy.MaxChars == 0 {
		cfg.Proxy.MaxChars = 5000
	}
	if cfg.Sync.MaxArticles == 0 {
		cfg.Sync.MaxArticles = 20
	}
	if cfg.Sync.MaxChars == 0 {
		cfg.Sync.MaxChars = 15000
	}
	if cfg.Sync.Timeout == 0 {
		cfg.Sync.Timeout = 15 * time.Second
	}
	if cfg.Sync.Workers == 0 {
		cfg.Sync.Workers = 5
	}
	if cfg.Sync.CacheDir == "" {
		home, _ := os.UserHomeDir()
		cfg.Sync.CacheDir = filepath.Join(home, ".cache", "kobo-news")
	}

	return &cfg, nil
}
