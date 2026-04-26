package feed

import (
	"context"
	"log/slog"
	"time"

	"github.com/Rokenrosh/arb-bot/exchange/binance"
	"github.com/Rokenrosh/arb-bot/exchange/okx"
	"github.com/Rokenrosh/arb-bot/types"
)

func Run(
	ctx context.Context,
	spots <-chan binance.SpotPrice,
	perps <-chan okx.PerpUpdate,
	out chan types.MarketData,
	maxSkew time.Duration, // e.g. 2s — reject if legs are more than this apart
	log *slog.Logger,
) error {
	var (
		lastSpot binance.SpotPrice
		lastPerp okx.PerpUpdate
	)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case sp := <-spots:
			lastSpot = sp
			tryEmit(ctx, &lastSpot, &lastPerp, out, maxSkew, log)
		case pu := <-perps:
			lastPerp = pu
			tryEmit(ctx, &lastSpot, &lastPerp, out, maxSkew, log)
		}
	}
}

func tryEmit(ctx context.Context, sp *binance.SpotPrice, pu *okx.PerpUpdate, out chan types.MarketData, maxSkew time.Duration, log *slog.Logger) {
	if !sp.Time.IsZero() && !pu.Time.IsZero() {
		skew := sp.Time.Sub(pu.Time).Abs()
		if skew <= maxSkew {
			md := types.MarketData{
				Symbol:      sp.Symbol,
				SpotPrice:   sp.Price,
				PerpPrice:   pu.PerpPrice,
				FundingRate: pu.FundingRate,
				Timestamp:   time.Now(),
			}
			select {
			case out <- md:
			default:
				select {
				case <-out:
				default:
				}
				select {
				case out <- md:
				case <-ctx.Done():
				}
			}
		} else {
			log.Warn("spot price and perp update are beyond skew", "skew", skew.String())
		}
	}
}
