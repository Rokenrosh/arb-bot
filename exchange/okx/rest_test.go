package okx_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Rokenrosh/arb-bot/exchange/okx"
)

func TestRESTClient_PlaceOrder(t *testing.T) {
	var gotHeaders http.Header

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v5/trade/order" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		gotHeaders = r.Header.Clone()
		resp := map[string]any{
			"code": "0",
			"msg":  "",
			"data": []map[string]string{
				{"ordId": "312269865356374016", "clOrdId": "", "sCode": "0", "sMsg": ""},
			},
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client := okx.NewRESTClient(srv.URL, "testapikey", "testsecret", "testpassphrase", slog.Default())

	resp, err := client.PlaceOrder(context.Background(), okx.OrderRequest{
		InstID:  "BTC-USDT-SWAP",
		TdMode:  okx.TdModeCross,
		Side:    okx.SideSell,
		OrdType: okx.OrdTypeMarket,
		Sz:      1,
	})
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.OrdID != "312269865356374016" {
		t.Errorf("ord_id: want 312269865356374016, got %s", resp.OrdID)
	}

	// Verify required OKX auth headers are present.
	for _, h := range []string{"Ok-Access-Key", "Ok-Access-Sign", "Ok-Access-Timestamp", "Ok-Access-Passphrase"} {
		if gotHeaders.Get(h) == "" {
			t.Errorf("missing required header: %s", h)
		}
	}
}

func TestRESTClient_PlaceOrderRejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{
			"code": "0",
			"msg":  "",
			"data": []map[string]string{
				{"ordId": "", "clOrdId": "", "sCode": "51000", "sMsg": "Parameter posSide error"},
			},
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client := okx.NewRESTClient(srv.URL, "key", "secret", "pass", slog.Default())

	_, err := client.PlaceOrder(context.Background(), okx.OrderRequest{
		InstID:  "BTC-USDT-SWAP",
		TdMode:  okx.TdModeCross,
		Side:    okx.SideSell,
		OrdType: okx.OrdTypeMarket,
		Sz:      1,
	})
	if err == nil {
		t.Fatal("expected error for rejected order (sCode != 0), got nil")
	}
}

func TestRESTClient_EnvelopeError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{
			"code": "50111",
			"msg":  "Invalid OK-ACCESS-KEY",
			"data": []any{},
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client := okx.NewRESTClient(srv.URL, "bad", "key", "pass", slog.Default())

	_, err := client.PlaceOrder(context.Background(), okx.OrderRequest{
		InstID:  "BTC-USDT-SWAP",
		TdMode:  okx.TdModeCross,
		Side:    okx.SideSell,
		OrdType: okx.OrdTypeMarket,
		Sz:      1,
	})
	if err == nil {
		t.Fatal("expected error for envelope code != 0, got nil")
	}
}
