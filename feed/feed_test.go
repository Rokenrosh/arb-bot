package feed_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Rokenrosh/arb-bot/exchange/binance"
	"github.com/Rokenrosh/arb-bot/exchange/okx"
	"github.com/Rokenrosh/arb-bot/feed"
	"github.com/Rokenrosh/arb-bot/types"
)

// captureHandler records slog records so tests can assert on logs.
type captureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r)
	h.mu.Unlock()
	return nil
}
func (h *captureHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }
func (h *captureHandler) WithAttrs(_ []slog.Attr) slog.Handler          { return h }
func (h *captureHandler) WithGroup(_ string) slog.Handler               { return h }

func (h *captureHandler) hasWarn(msg string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Level == slog.LevelWarn && r.Message == msg {
			return true
		}
	}
	return false
}

// TestRun_EmitsMarketData verifies that a fresh pair of updates
// produces a correctly populated MarketData on the output channel.
func TestRun_EmitsMarketData(t *testing.T) {
	spots := make(chan binance.SpotPrice, 1)
	perps := make(chan okx.PerpUpdate, 1)
	out := make(chan types.MarketData, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	go func() { feed.Run(ctx, spots, perps, out, 2*time.Second, slog.Default()) }()

	now := time.Now()
	spots <- binance.SpotPrice{Symbol: "BTCUSDT", Price: 43000.0, Time: now}
	perps <- okx.PerpUpdate{Symbol: "BTC-USDT-SWAP", PerpPrice: 43010.0, FundingRate: 0.0001, Time: now}

	select {
	case md := <-out:
		if md.SpotPrice != 43000.0 {
			t.Errorf("SpotPrice: want 43000, got %f", md.SpotPrice)
		}
		if md.PerpPrice != 43010.0 {
			t.Errorf("PerpPrice: want 43010, got %f", md.PerpPrice)
		}
		if md.FundingRate != 0.0001 {
			t.Errorf("FundingRate: want 0.0001, got %f", md.FundingRate)
		}
		if md.Timestamp.IsZero() {
			t.Error("Timestamp should not be zero")
		}
	case <-ctx.Done():
		t.Fatal("timeout: no MarketData emitted")
	}
}

// TestRun_NoEmitUntilBothLegsArrived verifies that a single leg arriving
// does not produce output — both spot and perp are required.
func TestRun_NoEmitUntilBothLegsArrived(t *testing.T) {
	spots := make(chan binance.SpotPrice, 1)
	perps := make(chan okx.PerpUpdate, 1)
	out := make(chan types.MarketData, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	go func() { feed.Run(ctx, spots, perps, out, 2*time.Second, slog.Default()) }()

	spots <- binance.SpotPrice{Symbol: "BTCUSDT", Price: 43000.0, Time: time.Now()}

	<-ctx.Done()
	if len(out) != 0 {
		t.Error("expected no MarketData when only spot leg arrived")
	}
}

// TestRun_NoEmitWhenSkewExceeded verifies that when the two legs are timestamped
// further apart than maxSkew, no MarketData is emitted and a warn is logged.
func TestRun_NoEmitWhenSkewExceeded(t *testing.T) {
	spots := make(chan binance.SpotPrice, 1)
	perps := make(chan okx.PerpUpdate, 1)
	out := make(chan types.MarketData, 1)

	h := &captureHandler{}
	log := slog.New(h)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	go func() { feed.Run(ctx, spots, perps, out, 2*time.Second, log) }()

	now := time.Now()
	spots <- binance.SpotPrice{Symbol: "BTCUSDT", Price: 43000.0, Time: now.Add(-5 * time.Second)}
	perps <- okx.PerpUpdate{Symbol: "BTC-USDT-SWAP", PerpPrice: 43010.0, Time: now}

	<-ctx.Done()

	if len(out) != 0 {
		t.Error("expected no MarketData when skew exceeded")
	}
	if !h.hasWarn("spot price and perp update are beyond skew") {
		t.Error("expected warn log for exceeded skew")
	}
}

// TestRun_MailboxEviction verifies that when the output channel is full,
// the stale snapshot is evicted and the latest one takes its place.
func TestRun_MailboxEviction(t *testing.T) {
	// Unbuffered inputs so each send blocks until feed reads it,
	// giving us ordering control without relying on scheduler timing.
	spots := make(chan binance.SpotPrice)
	perps := make(chan okx.PerpUpdate)
	out := make(chan types.MarketData, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Pre-fill the mailbox with a stale snapshot.
	out <- types.MarketData{SpotPrice: 1.0}

	go func() { feed.Run(ctx, spots, perps, out, 2*time.Second, slog.Default()) }()

	now := time.Now()
	// Each send blocks until feed reads — establishes happens-before for the receive.
	spots <- binance.SpotPrice{Symbol: "BTCUSDT", Price: 50000.0, Time: now}
	perps <- okx.PerpUpdate{Symbol: "BTC-USDT-SWAP", PerpPrice: 50010.0, FundingRate: 0.0002, Time: now}
	// Feed has received both values but tryEmit runs asynchronously after the receive.
	// A short sleep is sufficient — tryEmit is a handful of channel ops.
	time.Sleep(10 * time.Millisecond)

	select {
	case md := <-out:
		if md.SpotPrice != 50000.0 {
			t.Errorf("expected latest SpotPrice 50000 after eviction, got %f", md.SpotPrice)
		}
		if md.PerpPrice != 50010.0 {
			t.Errorf("expected latest PerpPrice 50010 after eviction, got %f", md.PerpPrice)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout: mailbox not updated with latest value")
	}
}

// TestRun_OrderIndependent verifies that perp arriving before spot
// produces the same result as spot arriving before perp.
func TestRun_OrderIndependent(t *testing.T) {
	spots := make(chan binance.SpotPrice, 1)
	perps := make(chan okx.PerpUpdate, 1)
	out := make(chan types.MarketData, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	go func() { feed.Run(ctx, spots, perps, out, 2*time.Second, slog.Default()) }()

	// Perp arrives first this time.
	now := time.Now()
	perps <- okx.PerpUpdate{Symbol: "BTC-USDT-SWAP", PerpPrice: 43010.0, FundingRate: 0.0001, Time: now}
	spots <- binance.SpotPrice{Symbol: "BTCUSDT", Price: 43000.0, Time: now}

	select {
	case md := <-out:
		if md.SpotPrice != 43000.0 || md.PerpPrice != 43010.0 {
			t.Errorf("unexpected MarketData: spot=%f perp=%f", md.SpotPrice, md.PerpPrice)
		}
	case <-ctx.Done():
		t.Fatal("timeout: no MarketData emitted when perp arrived before spot")
	}
}

// TestRun_ContextCancellation verifies Run returns context.Canceled
// promptly when the context is cancelled.
func TestRun_ContextCancellation(t *testing.T) {
	spots := make(chan binance.SpotPrice)
	perps := make(chan okx.PerpUpdate)
	out := make(chan types.MarketData, 1)

	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- feed.Run(ctx, spots, perps, out, 2*time.Second, slog.Default()) }()

	cancel()

	select {
	case err := <-errCh:
		if err != context.Canceled {
			t.Errorf("want context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}
