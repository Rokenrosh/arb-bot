package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the top-level configuration for the arb bot.
type Config struct {
	CapitalUSDT float64         `yaml:"capital_usdt"`
	Strategy    StrategyConfig  `yaml:"strategy"`
	Risk        RiskConfig      `yaml:"risk"`
	Exchanges   ExchangesConfig `yaml:"exchanges"`
	PaperMode   bool            `yaml:"paper_mode"`
}

type StrategyConfig struct {
	OpenThreshold   float64       `yaml:"open_threshold"`
	CloseThreshold  float64       `yaml:"close_threshold"`
	MaxBasisBps     float64       `yaml:"max_basis_bps"`
	MaxHoldDuration time.Duration `yaml:"max_hold_duration"`
}

type RiskConfig struct {
	MaxExposureUSDT  float64 `yaml:"max_exposure_usdt"`
	MaxPositionUSDT  float64 `yaml:"max_position_usdt"`
	MaxDailyLossUSDT float64 `yaml:"max_daily_loss_usdt"`
}

type ExchangesConfig struct {
	Binance BinanceConfig `yaml:"binance"`
	OKX     OKXConfig     `yaml:"okx"`
}

type BinanceConfig struct {
	APIKey    string `yaml:"api_key"`
	APISecret string `yaml:"api_secret"`
	BaseURL   string `yaml:"base_url"`
	WSURL     string `yaml:"ws_url"`
}

type OKXConfig struct {
	APIKey     string `yaml:"api_key"`
	APISecret  string `yaml:"api_secret"`
	Passphrase string `yaml:"passphrase"`
	BaseURL    string `yaml:"base_url"`
	WSURL      string `yaml:"ws_url"`
}

// Load reads config from path, expanding environment variables.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}
	expanded := os.ExpandEnv(string(data))
	var cfg Config
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	setDefaults(&cfg)
	return cfg, nil
}

func setDefaults(cfg *Config) {
	b := &cfg.Exchanges.Binance
	if b.BaseURL == "" {
		b.BaseURL = "https://api.binance.com"
	}
	if b.WSURL == "" {
		b.WSURL = "wss://stream.binance.com:9443/ws"
	}
	o := &cfg.Exchanges.OKX
	if o.BaseURL == "" {
		o.BaseURL = "https://www.okx.com"
	}
	if o.WSURL == "" {
		o.WSURL = "wss://ws.okx.com:8443/ws/v5/public"
	}
}
