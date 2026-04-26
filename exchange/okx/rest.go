package okx

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

// TdMode is the trading mode for OKX perp orders.
type TdMode string

const (
	TdModeCross    TdMode = "cross"
	TdModeIsolated TdMode = "isolated"
	TdModeCash     TdMode = "cash" // spot
)

// Side is the order direction.
type Side string

const (
	SideBuy  Side = "buy"
	SideSell Side = "sell"
)

// OrdType is the OKX order type.
type OrdType string

const (
	OrdTypeMarket OrdType = "market"
	OrdTypeLimit  OrdType = "limit"
)

// OrderRequest describes a perp order to place on OKX.
type OrderRequest struct {
	InstID  string
	TdMode  TdMode
	Side    Side
	OrdType OrdType
	Sz      float64 // size in contracts
	Px      float64 // price (limit orders only)
}

// OrderResponse is the relevant fields from OKX's per-order data.
type OrderResponse struct {
	OrdID   string `json:"ordId"`
	ClOrdID string `json:"clOrdId"`
	SCode   string `json:"sCode"` // "0" = success
	SMsg    string `json:"sMsg"`
}

type okxEnvelope struct {
	Code string          `json:"code"`
	Msg  string          `json:"msg"`
	Data json.RawMessage `json:"data"`
}

type cancelOrderReq struct {
	InstID string `json:"instId"`
	OrdID  string `json:"ordId"`
}

// RESTClient places and cancels orders on OKX.
type RESTClient struct {
	baseURL    string
	apiKey     string
	apiSecret  string
	passphrase string
	http       *http.Client
	log        *slog.Logger
}

// NewRESTClient creates an OKX REST client.
func NewRESTClient(baseURL, apiKey, apiSecret, passphrase string, log *slog.Logger) *RESTClient {
	return &RESTClient{
		baseURL:    baseURL,
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		passphrase: passphrase,
		http:       &http.Client{Timeout: 10 * time.Second},
		log:        log,
	}
}

// PlaceOrder submits a perp order to OKX and returns the exchange response.
func (c *RESTClient) PlaceOrder(ctx context.Context, req OrderRequest) (OrderResponse, error) {
	type reqBody struct {
		InstID  string `json:"instId"`
		TdMode  string `json:"tdMode"`
		Side    string `json:"side"`
		OrdType string `json:"ordType"`
		Sz      string `json:"sz"`
		Px      string `json:"px,omitempty"`
	}

	body := reqBody{
		InstID:  req.InstID,
		TdMode:  string(req.TdMode),
		Side:    string(req.Side),
		OrdType: string(req.OrdType),
		Sz:      fmt.Sprintf("%g", req.Sz),
	}
	if req.OrdType == OrdTypeLimit {
		body.Px = fmt.Sprintf("%g", req.Px)
	}

	rawBody, err := json.Marshal(body)
	if err != nil {
		return OrderResponse{}, fmt.Errorf("marshal body: %w", err)
	}

	c.log.Info("okx place order",
		"inst_id", req.InstID,
		"side", req.Side,
		"ord_type", req.OrdType,
		"sz", req.Sz,
	)

	data, err := c.doRequest(ctx, http.MethodPost, "/api/v5/trade/order", rawBody)
	if err != nil {
		return OrderResponse{}, err
	}

	var orders []OrderResponse
	if err := json.Unmarshal(data, &orders); err != nil {
		return OrderResponse{}, fmt.Errorf("unmarshal orders: %w", err)
	}
	if len(orders) == 0 {
		return OrderResponse{}, fmt.Errorf("empty order response")
	}
	if orders[0].SCode != "0" {
		return OrderResponse{}, fmt.Errorf("order rejected [%s]: %s", orders[0].SCode, orders[0].SMsg)
	}

	c.log.Info("okx order placed", "ord_id", orders[0].OrdID, "inst_id", req.InstID)
	return orders[0], nil
}

// CancelOrder cancels an OKX order by instrument and order ID.
func (c *RESTClient) CancelOrder(ctx context.Context, instID, ordID string) error {
	rawBody, _ := json.Marshal(cancelOrderReq{InstID: instID, OrdID: ordID})

	c.log.Info("okx cancel order", "inst_id", instID, "ord_id", ordID)

	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v5/trade/cancel-order", rawBody); err != nil {
		return err
	}

	c.log.Info("okx order cancelled", "inst_id", instID, "ord_id", ordID)
	return nil
}

func (c *RESTClient) doRequest(ctx context.Context, method, path string, body []byte) (json.RawMessage, error) {
	// OKX timestamp format: ISO 8601 UTC milliseconds.
	ts := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	sig := c.sign(ts, method, path, body)

	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("OK-ACCESS-KEY", c.apiKey)
	req.Header.Set("OK-ACCESS-SIGN", sig)
	req.Header.Set("OK-ACCESS-TIMESTAMP", ts)
	req.Header.Set("OK-ACCESS-PASSPHRASE", c.passphrase)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}

	var env okxEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("unmarshal envelope: %w", err)
	}
	if env.Code != "0" {
		return nil, fmt.Errorf("okx error [%s]: %s", env.Code, env.Msg)
	}

	return env.Data, nil
}

// sign produces the base64-encoded HMAC-SHA256 signature required by OKX.
// message = timestamp + METHOD + requestPath + body
func (c *RESTClient) sign(timestamp, method, path string, body []byte) string {
	msg := timestamp + method + path
	if len(body) > 0 {
		msg += string(body)
	}
	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	mac.Write([]byte(msg))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
