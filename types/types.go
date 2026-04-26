package types

import "time"

// MarketData is the canonical feed message consumed by the strategy.
type MarketData struct {
	Symbol      string
	SpotPrice   float64
	PerpPrice   float64
	FundingRate float64 // per 8h, e.g. 0.0001 = 0.01%
	Timestamp   time.Time
}

// Action describes what the strategy wants to do.
type Action int

const (
	Hold  Action = iota
	Open
	Close
)

func (a Action) String() string {
	switch a {
	case Hold:
		return "Hold"
	case Open:
		return "Open"
	case Close:
		return "Close"
	default:
		return "Unknown"
	}
}

// Signal is emitted by the strategy and consumed by the risk manager.
type Signal struct {
	Action Action
	Size   float64 // in USDT
	Reason string
}

// Position holds the current open position state.
type Position struct {
	SpotQty        float64
	PerpQty        float64
	EntrySpot      float64
	EntryPerp      float64
	OpenedAt       time.Time
	FundingAccrued float64
}

// IsOpen reports whether there is an active position.
func (p *Position) IsOpen() bool {
	return p.SpotQty > 0 || p.PerpQty > 0
}
