package okx_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/Rokenrosh/arb-bot/exchange/okx"
)

var wsUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func TestWSClient_ReceivesPerpUpdates(t *testing.T) {
	fundingMsg := map[string]any{
		"arg":  map[string]string{"channel": "funding-rate", "instId": "BTC-USDT-SWAP"},
		"data": []map[string]string{{"instId": "BTC-USDT-SWAP", "fundingRate": "0.0001"}},
	}
	tickerMsg := map[string]any{
		"arg": map[string]string{"channel": "tickers", "instId": "BTC-USDT-SWAP"},
		"data": []map[string]string{
			{"instId": "BTC-USDT-SWAP", "bidPx": "43000.0", "askPx": "43002.0"},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer conn.Close()

		// Consume the subscribe message.
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}

		// Confirm subscription.
		conn.WriteJSON(map[string]string{"event": "subscribe", "channel": "tickers"})

		// Send funding rate before ticker so the update carries the correct rate.
		raw, _ := json.Marshal(fundingMsg)
		conn.WriteMessage(websocket.TextMessage, raw)

		raw, _ = json.Marshal(tickerMsg)
		conn.WriteMessage(websocket.TextMessage, raw)

		time.Sleep(2 * time.Second)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := okx.NewWSClient(wsURL, "BTC-USDT-SWAP", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()

	select {
	case upd := <-client.Updates():
		wantPrice := (43000.0 + 43002.0) / 2
		if upd.PerpPrice != wantPrice {
			t.Errorf("price: want %f, got %f", wantPrice, upd.PerpPrice)
		}
		if upd.FundingRate != 0.0001 {
			t.Errorf("funding_rate: want 0.0001, got %f", upd.FundingRate)
		}
		if upd.Symbol != "BTC-USDT-SWAP" {
			t.Errorf("symbol: want BTC-USDT-SWAP, got %s", upd.Symbol)
		}
	case <-ctx.Done():
		t.Fatal("timeout waiting for perp update")
	}
}

func TestWSClient_FundingRateDefaultsToZero(t *testing.T) {
	// Ticker arrives before any funding-rate message; rate should be zero.
	tickerMsg := map[string]any{
		"arg": map[string]string{"channel": "tickers", "instId": "BTC-USDT-SWAP"},
		"data": []map[string]string{
			{"instId": "BTC-USDT-SWAP", "bidPx": "50000.0", "askPx": "50002.0"},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.ReadMessage() // consume subscribe
		raw, _ := json.Marshal(tickerMsg)
		conn.WriteMessage(websocket.TextMessage, raw)
		time.Sleep(2 * time.Second)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := okx.NewWSClient(wsURL, "BTC-USDT-SWAP", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()

	select {
	case upd := <-client.Updates():
		if upd.FundingRate != 0 {
			t.Errorf("funding_rate: want 0 (no rate message yet), got %f", upd.FundingRate)
		}
	case <-ctx.Done():
		t.Fatal("timeout")
	}
}

func TestWSClient_HeartbeatPong(t *testing.T) {
	// Server sends "ping"; client must not disconnect.
	tickerMsg := map[string]any{
		"arg": map[string]string{"channel": "tickers", "instId": "BTC-USDT-SWAP"},
		"data": []map[string]string{
			{"instId": "BTC-USDT-SWAP", "bidPx": "40000.0", "askPx": "40001.0"},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.ReadMessage() // consume subscribe

		// Interleave a "ping" frame before the ticker.
		conn.WriteMessage(websocket.TextMessage, []byte("ping"))

		raw, _ := json.Marshal(tickerMsg)
		conn.WriteMessage(websocket.TextMessage, raw)

		time.Sleep(2 * time.Second)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := okx.NewWSClient(wsURL, "BTC-USDT-SWAP", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()

	select {
	case <-client.Updates():
		// received update despite ping interleave — heartbeat handled correctly
	case <-ctx.Done():
		t.Fatal("timeout: client disconnected on server ping instead of ignoring it")
	}
}

func TestWSClient_Reconnects(t *testing.T) {
	var connectCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		connectCount.Add(1)
		conn.Close()
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := okx.NewWSClient(wsURL, "BTC-USDT-SWAP", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()
	<-ctx.Done()

	if n := connectCount.Load(); n < 2 {
		t.Errorf("expected ≥2 connections (reconnect logic), got %d", n)
	}
}
