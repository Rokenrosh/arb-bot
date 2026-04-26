package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	bPingInterval    = 20 * time.Second
	bPongWait        = 60 * time.Second
	bWriteWait       = 10 * time.Second
	bInitialBackoff  = time.Second
	bMaxBackoff      = 60 * time.Second
	bStableThreshold = 30 * time.Second
)

// SpotPrice is a spot price update from Binance.
type SpotPrice struct {
	Symbol string
	Price  float64 // mid: (bid+ask)/2
	Time   time.Time
}

// bookTickerMsg is the raw Binance bookTicker stream message.
type bookTickerMsg struct {
	Symbol   string `json:"s"`
	BidPrice string `json:"b"`
	AskPrice string `json:"a"`
}

// WSClient streams Binance spot book-ticker prices.
type WSClient struct {
	wsURL  string
	symbol string // lowercase, e.g. "btcusdt"
	prices chan SpotPrice
	log    *slog.Logger
}

// NewWSClient creates a Binance WebSocket client.
// symbol should be lowercase, e.g. "btcusdt".
func NewWSClient(wsURL, symbol string, log *slog.Logger) *WSClient {
	return &WSClient{
		wsURL:  wsURL,
		symbol: strings.ToLower(symbol),
		prices: make(chan SpotPrice, 64),
		log:    log,
	}
}

// Prices returns a read-only channel of spot price updates.
func (c *WSClient) Prices() <-chan SpotPrice {
	return c.prices
}

// Run connects to Binance and streams spot prices until ctx is cancelled.
// Reconnects with exponential backoff on any disconnect.
func (c *WSClient) Run(ctx context.Context) error {
	backoff := bInitialBackoff
	for {
		start := time.Now()
		err := c.connect(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Reset backoff after a stable connection to avoid punishing transient drops.
		if time.Since(start) > bStableThreshold {
			backoff = bInitialBackoff
		}
		c.log.Warn("binance ws disconnected",
			"symbol", c.symbol,
			"err", err,
			"reconnect_in", backoff,
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, bMaxBackoff)
	}
}

func (c *WSClient) connect(ctx context.Context) error {
	url := fmt.Sprintf("%s/%s@bookTicker", c.wsURL, c.symbol)
	c.log.Info("binance ws connecting", "url", url)

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, url, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	c.log.Info("binance ws connected", "symbol", c.symbol)

	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(bPongWait))
	})

	done := make(chan struct{})
	defer close(done)

	go func() {
		ticker := time.NewTicker(bPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = conn.SetWriteDeadline(time.Now().Add(bWriteWait))
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			case <-ctx.Done():
				_ = conn.SetWriteDeadline(time.Now().Add(bWriteWait))
				_ = conn.WriteMessage(websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				return
			case <-done:
				return
			}
		}
	}()

	_ = conn.SetReadDeadline(time.Now().Add(bPongWait))

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("read: %w", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(bPongWait))

		sp, err := parseBookTicker(raw)
		if err != nil {
			c.log.Warn("binance ws parse error", "err", err, "raw", string(raw))
			continue
		}

		c.log.Debug("binance spot", "symbol", sp.Symbol, "price", sp.Price)

		select {
		case c.prices <- sp:
		default:
			c.log.Debug("binance price channel full, dropping update")
		}
	}
}

func parseBookTicker(raw []byte) (SpotPrice, error) {
	var tick bookTickerMsg
	if err := json.Unmarshal(raw, &tick); err != nil {
		return SpotPrice{}, fmt.Errorf("unmarshal: %w", err)
	}
	bid, err := strconv.ParseFloat(tick.BidPrice, 64)
	if err != nil {
		return SpotPrice{}, fmt.Errorf("parse bid %q: %w", tick.BidPrice, err)
	}
	ask, err := strconv.ParseFloat(tick.AskPrice, 64)
	if err != nil {
		return SpotPrice{}, fmt.Errorf("parse ask %q: %w", tick.AskPrice, err)
	}
	return SpotPrice{
		Symbol: tick.Symbol,
		Price:  (bid + ask) / 2,
		Time:   time.Now(),
	}, nil
}
