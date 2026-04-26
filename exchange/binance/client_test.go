package binance_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/Rokenrosh/arb-bot/exchange/binance"
	"log/slog"
)

var wsUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func TestWSClient_ReceivesSpotPrices(t *testing.T) {
	messages := []map[string]string{
		{"s": "BTCUSDT", "b": "43000.00", "a": "43002.00"},
		{"s": "BTCUSDT", "b": "43100.00", "a": "43102.00"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer conn.Close()
		for _, msg := range messages {
			raw, _ := json.Marshal(msg)
			if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
				return
			}
		}
		// Hold the connection open so the client doesn't see a premature EOF.
		time.Sleep(2 * time.Second)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := binance.NewWSClient(wsURL, "btcusdt", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()

	var prices []binance.SpotPrice
	for i := 0; i < len(messages); i++ {
		select {
		case p := <-client.Prices():
			prices = append(prices, p)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for price %d", i)
		}
	}

	if len(prices) != 2 {
		t.Fatalf("want 2 prices, got %d", len(prices))
	}

	want0 := (43000.0 + 43002.0) / 2
	if prices[0].Price != want0 {
		t.Errorf("prices[0]: want %f, got %f", want0, prices[0].Price)
	}
	if prices[0].Symbol != "BTCUSDT" {
		t.Errorf("symbol: want BTCUSDT, got %s", prices[0].Symbol)
	}

	want1 := (43100.0 + 43102.0) / 2
	if prices[1].Price != want1 {
		t.Errorf("prices[1]: want %f, got %f", want1, prices[1].Price)
	}
}

func TestWSClient_DropsInvalidMessages(t *testing.T) {
	valid := map[string]string{"s": "BTCUSDT", "b": "50000.00", "a": "50001.00"}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Bad JSON first, then a valid message.
		conn.WriteMessage(websocket.TextMessage, []byte("not json"))
		raw, _ := json.Marshal(valid)
		conn.WriteMessage(websocket.TextMessage, raw)
		time.Sleep(2 * time.Second)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := binance.NewWSClient(wsURL, "btcusdt", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()

	select {
	case p := <-client.Prices():
		want := (50000.0 + 50001.0) / 2
		if p.Price != want {
			t.Errorf("price: want %f, got %f", want, p.Price)
		}
	case <-ctx.Done():
		t.Fatal("timeout: valid message not received after invalid one")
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
		conn.Close() // immediate close forces the client to reconnect
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client := binance.NewWSClient(wsURL, "btcusdt", slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() { _ = client.Run(ctx) }()
	<-ctx.Done()

	if n := connectCount.Load(); n < 2 {
		t.Errorf("expected ≥2 connections (reconnect logic), got %d", n)
	}
}
