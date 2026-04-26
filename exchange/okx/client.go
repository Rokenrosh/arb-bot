package okx

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	oPingInterval    = 25 * time.Second
	oReadWait        = 60 * time.Second
	oWriteWait       = 10 * time.Second
	oInitialBackoff  = time.Second
	oMaxBackoff      = 60 * time.Second
	oStableThreshold = 30 * time.Second
)

// PerpUpdate is a perp price + funding rate update from OKX.
type PerpUpdate struct {
	Symbol      string
	PerpPrice   float64 // mid: (bid+ask)/2
	FundingRate float64 // per 8h
	Time        time.Time
}

type subscribeMsg struct {
	Op   string       `json:"op"`
	Args []channelArg `json:"args"`
}

type channelArg struct {
	Channel string `json:"channel"`
	InstID  string `json:"instId"`
}

type wsEnvelope struct {
	Event string          `json:"event"`
	Code  string          `json:"code"`
	Msg   string          `json:"msg"`
	Arg   channelArg      `json:"arg"`
	Data  json.RawMessage `json:"data"`
}

type tickerData struct {
	InstID string `json:"instId"`
	BidPx  string `json:"bidPx"`
	AskPx  string `json:"askPx"`
}

type fundingRateData struct {
	InstID      string `json:"instId"`
	FundingRate string `json:"fundingRate"`
}

// WSClient streams OKX perp prices and funding rates.
type WSClient struct {
	wsURL  string
	instID string // OKX instrument ID, e.g. "BTC-USDT-SWAP"
	updates chan PerpUpdate
	log    *slog.Logger

	mu          sync.Mutex
	fundingRate float64
}

// NewWSClient creates an OKX WebSocket client for a perp instrument.
// instID should be in OKX format, e.g. "BTC-USDT-SWAP".
func NewWSClient(wsURL, instID string, log *slog.Logger) *WSClient {
	return &WSClient{
		wsURL:   wsURL,
		instID:  instID,
		updates: make(chan PerpUpdate, 64),
		log:     log,
	}
}

// Updates returns a read-only channel receiving perp updates.
func (c *WSClient) Updates() <-chan PerpUpdate {
	return c.updates
}

// Run connects to OKX and streams perp updates until ctx is cancelled.
// Reconnects with exponential backoff on any disconnect.
func (c *WSClient) Run(ctx context.Context) error {
	backoff := oInitialBackoff
	for {
		start := time.Now()
		err := c.connect(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Since(start) > oStableThreshold {
			backoff = oInitialBackoff
		}
		c.log.Warn("okx ws disconnected",
			"inst_id", c.instID,
			"err", err,
			"reconnect_in", backoff,
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, oMaxBackoff)
	}
}

func (c *WSClient) connect(ctx context.Context) error {
	c.log.Info("okx ws connecting", "url", c.wsURL, "inst_id", c.instID)

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	c.log.Info("okx ws connected", "inst_id", c.instID)

	// Subscribe to tickers and funding-rate channels.
	_ = conn.SetWriteDeadline(time.Now().Add(oWriteWait))
	err = conn.WriteJSON(subscribeMsg{
		Op: "subscribe",
		Args: []channelArg{
			{Channel: "tickers", InstID: c.instID},
			{Channel: "funding-rate", InstID: c.instID},
		},
	})
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	done := make(chan struct{})
	defer close(done)

	// OKX requires a text-frame "ping" every 30s or the server closes the connection.
	go func() {
		ticker := time.NewTicker(oPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = conn.SetWriteDeadline(time.Now().Add(oWriteWait))
				if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
					return
				}
			case <-ctx.Done():
				_ = conn.SetWriteDeadline(time.Now().Add(oWriteWait))
				_ = conn.WriteMessage(websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				return
			case <-done:
				return
			}
		}
	}()

	_ = conn.SetReadDeadline(time.Now().Add(oReadWait))

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("read: %w", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(oReadWait))

		switch string(raw) {
		case "pong":
			// Server acknowledged our ping.
			continue
		case "ping":
			// Server-initiated keepalive; must respond with "pong" or server closes the conn.
			_ = conn.SetWriteDeadline(time.Now().Add(oWriteWait))
			if err := conn.WriteMessage(websocket.TextMessage, []byte("pong")); err != nil {
				return fmt.Errorf("write pong: %w", err)
			}
			continue
		}

		if err := c.handleMessage(raw); err != nil {
			c.log.Warn("okx ws handle error", "err", err, "raw", string(raw))
		}
	}
}

func (c *WSClient) handleMessage(raw []byte) error {
	var env wsEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	// Control events: subscribe confirmation, errors.
	if env.Event != "" {
		switch env.Event {
		case "subscribe":
			c.log.Info("okx ws subscribed", "channel", env.Arg.Channel, "inst_id", env.Arg.InstID)
		case "error":
			return fmt.Errorf("okx error %s: %s", env.Code, env.Msg)
		}
		return nil
	}

	switch env.Arg.Channel {
	case "tickers":
		return c.handleTicker(env.Data)
	case "funding-rate":
		return c.handleFundingRate(env.Data)
	default:
		c.log.Debug("okx ws unknown channel", "channel", env.Arg.Channel)
	}
	return nil
}

func (c *WSClient) handleTicker(data json.RawMessage) error {
	var tickers []tickerData
	if err := json.Unmarshal(data, &tickers); err != nil {
		return fmt.Errorf("unmarshal tickers: %w", err)
	}
	if len(tickers) == 0 {
		return nil
	}
	t := tickers[0]

	bid, err := strconv.ParseFloat(t.BidPx, 64)
	if err != nil {
		return fmt.Errorf("parse bid %q: %w", t.BidPx, err)
	}
	ask, err := strconv.ParseFloat(t.AskPx, 64)
	if err != nil {
		return fmt.Errorf("parse ask %q: %w", t.AskPx, err)
	}

	c.mu.Lock()
	fr := c.fundingRate
	c.mu.Unlock()

	upd := PerpUpdate{
		Symbol:      t.InstID,
		PerpPrice:   (bid + ask) / 2,
		FundingRate: fr,
		Time:        time.Now(),
	}

	c.log.Debug("okx perp", "symbol", upd.Symbol, "price", upd.PerpPrice, "funding_rate", fr)

	select {
	case c.updates <- upd:
	default:
		c.log.Debug("okx update channel full, dropping update")
	}
	return nil
}

func (c *WSClient) handleFundingRate(data json.RawMessage) error {
	var rates []fundingRateData
	if err := json.Unmarshal(data, &rates); err != nil {
		return fmt.Errorf("unmarshal funding rate: %w", err)
	}
	if len(rates) == 0 {
		return nil
	}
	fr, err := strconv.ParseFloat(rates[0].FundingRate, 64)
	if err != nil {
		return fmt.Errorf("parse funding rate %q: %w", rates[0].FundingRate, err)
	}

	c.mu.Lock()
	c.fundingRate = fr
	c.mu.Unlock()

	c.log.Info("okx funding rate updated", "inst_id", c.instID, "rate", fr)
	return nil
}
