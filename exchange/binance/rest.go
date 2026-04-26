package binance

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Side is the order direction.
type Side string

const (
	SideBuy  Side = "BUY"
	SideSell Side = "SELL"
)

// OrderType is the Binance order type.
type OrderType string

const (
	OrderTypeMarket OrderType = "MARKET"
	OrderTypeLimit  OrderType = "LIMIT"
)

// OrderRequest describes a spot order to place.
type OrderRequest struct {
	Symbol   string
	Side     Side
	Type     OrderType
	Quantity float64
	Price    float64 // required for LIMIT orders
}

// OrderResponse is the relevant subset of Binance's order response.
type OrderResponse struct {
	OrderID             int64   `json:"orderId"`
	ClientOrderID       string  `json:"clientOrderId"`
	Symbol              string  `json:"symbol"`
	Side                string  `json:"side"`
	Status              string  `json:"status"`
	ExecutedQty         float64 `json:"executedQty,string"`
	CummulativeQuoteQty float64 `json:"cummulativeQuoteQty,string"`
	Price               float64 `json:"price,string"`
}

// RESTClient places and cancels orders on Binance spot.
type RESTClient struct {
	baseURL   string
	apiKey    string
	apiSecret string
	http      *http.Client
	log       *slog.Logger
}

// NewRESTClient creates a Binance REST client.
func NewRESTClient(baseURL, apiKey, apiSecret string, log *slog.Logger) *RESTClient {
	return &RESTClient{
		baseURL:   baseURL,
		apiKey:    apiKey,
		apiSecret: apiSecret,
		http:      &http.Client{Timeout: 10 * time.Second},
		log:       log,
	}
}

// PlaceOrder submits a spot order and returns the exchange response.
func (c *RESTClient) PlaceOrder(ctx context.Context, req OrderRequest) (OrderResponse, error) {
	params := url.Values{}
	params.Set("symbol", req.Symbol)
	params.Set("side", string(req.Side))
	params.Set("type", string(req.Type))
	params.Set("quantity", strconv.FormatFloat(req.Quantity, 'f', -1, 64))
	if req.Type == OrderTypeLimit {
		params.Set("price", strconv.FormatFloat(req.Price, 'f', -1, 64))
		params.Set("timeInForce", "GTC")
	}
	params.Set("recvWindow", "5000")
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))
	params.Set("signature", signQuery(params.Encode(), c.apiSecret))

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/api/v3/order?"+params.Encode(), nil)
	if err != nil {
		return OrderResponse{}, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("X-MBX-APIKEY", c.apiKey)

	c.log.Info("binance place order",
		"symbol", req.Symbol,
		"side", req.Side,
		"type", req.Type,
		"qty", req.Quantity,
	)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return OrderResponse{}, fmt.Errorf("http: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return OrderResponse{}, fmt.Errorf("read body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return OrderResponse{}, fmt.Errorf("http %d: %s", resp.StatusCode, body)
	}

	var out OrderResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return OrderResponse{}, fmt.Errorf("unmarshal: %w", err)
	}

	c.log.Info("binance order placed",
		"order_id", out.OrderID,
		"symbol", out.Symbol,
		"status", out.Status,
		"executed_qty", out.ExecutedQty,
	)
	return out, nil
}

// CancelOrder cancels an existing spot order by ID.
func (c *RESTClient) CancelOrder(ctx context.Context, symbol string, orderID int64) error {
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("orderId", strconv.FormatInt(orderID, 10))
	params.Set("recvWindow", "5000")
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))
	params.Set("signature", signQuery(params.Encode(), c.apiSecret))

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete,
		c.baseURL+"/api/v3/order?"+params.Encode(), nil)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("X-MBX-APIKEY", c.apiKey)

	c.log.Info("binance cancel order", "symbol", symbol, "order_id", orderID)

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("http: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("http %d: %s", resp.StatusCode, body)
	}

	c.log.Info("binance order cancelled", "symbol", symbol, "order_id", orderID)
	return nil
}

// signQuery returns the HMAC-SHA256 hex signature of message using secret.
func signQuery(message, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(message))
	return hex.EncodeToString(mac.Sum(nil))
}
