package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Rokenrosh/arb-bot/config"
	"github.com/Rokenrosh/arb-bot/exchange/binance"
	"github.com/Rokenrosh/arb-bot/exchange/okx"
	"github.com/Rokenrosh/arb-bot/feed"
	"github.com/Rokenrosh/arb-bot/types"
)

func main() {
	cfgPath := flag.String("config", "config/config.yaml", "path to config file")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Error("load config", "err", err)
		os.Exit(1)
	}

	log.Info("arb-bot starting",
		"capital_usdt", cfg.CapitalUSDT,
		"paper_mode", cfg.PaperMode,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	binanceWS := binance.NewWSClient(
		cfg.Exchanges.Binance.WSURL,
		"btcusdt",
		log.With("component", "binance_ws"),
	)
	okxWS := okx.NewWSClient(
		cfg.Exchanges.OKX.WSURL,
		"BTC-USDT-SWAP",
		log.With("component", "okx_ws"),
	)

	outCh := make(chan types.MarketData, 1)

	errCh := make(chan error, 3)
	go func() { errCh <- binanceWS.Run(ctx) }()
	go func() { errCh <- okxWS.Run(ctx) }()
	go func() {
		errCh <- feed.Run(ctx, binanceWS.Prices(), okxWS.Updates(), outCh, 2*time.Second, log)
	}()

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil {
			log.Error("exchange client fatal error", "err", err)
			os.Exit(1)
		}
	}
}
