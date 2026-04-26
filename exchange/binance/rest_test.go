package binance_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Rokenrosh/arb-bot/exchange/binance"
)

func TestRESTClient_PlaceOrder(t *testing.T) {
	var gotParams map[string]string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v3/order" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gotParams = make(map[string]string)
		for k, v := range r.Form {
			gotParams[k] = v[0]
		}
		resp := map[string]any{
			"orderId":             12345,
			"clientOrderId":       "test123",
			"symbol":              "BTCUSDT",
			"side":                "BUY",
			"status":              "FILLED",
			"executedQty":         "0.001",
			"cummulativeQuoteQty": "43.00",
			"price":               "43000.00",
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client := binance.NewRESTClient(srv.URL, "testapikey", "testsecret", slog.Default())

	resp, err := client.PlaceOrder(context.Background(), binance.OrderRequest{
		Symbol:   "BTCUSDT",
		Side:     binance.SideBuy,
		Type:     binance.OrderTypeMarket,
		Quantity: 0.001,
	})
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.OrderID != 12345 {
		t.Errorf("order_id: want 12345, got %d", resp.OrderID)
	}
	if resp.Status != "FILLED" {
		t.Errorf("status: want FILLED, got %s", resp.Status)
	}
	if gotParams["symbol"] != "BTCUSDT" {
		t.Errorf("symbol: want BTCUSDT, got %s", gotParams["symbol"])
	}
	if gotParams["side"] != "BUY" {
		t.Errorf("side: want BUY, got %s", gotParams["side"])
	}
	if gotParams["signature"] == "" {
		t.Error("HMAC signature missing from request")
	}
	if gotParams["timestamp"] == "" {
		t.Error("timestamp missing from request")
	}
}

func TestRESTClient_PlaceOrderLimit(t *testing.T) {
	var gotParams map[string]string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		gotParams = make(map[string]string)
		for k, v := range r.Form {
			gotParams[k] = v[0]
		}
		resp := map[string]any{
			"orderId":             99,
			"clientOrderId":       "",
			"symbol":              "BTCUSDT",
			"side":                "SELL",
			"status":              "NEW",
			"executedQty":         "0",
			"cummulativeQuoteQty": "0",
			"price":               "44000.00",
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client := binance.NewRESTClient(srv.URL, "key", "secret", slog.Default())

	_, err := client.PlaceOrder(context.Background(), binance.OrderRequest{
		Symbol:   "BTCUSDT",
		Side:     binance.SideSell,
		Type:     binance.OrderTypeLimit,
		Quantity: 0.001,
		Price:    44000.0,
	})
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if gotParams["timeInForce"] != "GTC" {
		t.Errorf("timeInForce: want GTC, got %s", gotParams["timeInForce"])
	}
	if gotParams["price"] == "" {
		t.Error("price missing from limit order request")
	}
}

func TestRESTClient_PlaceOrderHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"code": -2014, "msg": "API-key format invalid."}`))
	}))
	defer srv.Close()

	client := binance.NewRESTClient(srv.URL, "bad", "key", slog.Default())

	_, err := client.PlaceOrder(context.Background(), binance.OrderRequest{
		Symbol:   "BTCUSDT",
		Side:     binance.SideBuy,
		Type:     binance.OrderTypeMarket,
		Quantity: 0.001,
	})
	if err == nil {
		t.Fatal("expected error for HTTP 401, got nil")
	}
}
