package catalog

import (
	"context"
	"fmt"
	"testing"

	"github.com/banbox/banbot/internal/testutil"
)

func TestDb(t *testing.T) {
	testutil.RequireIntegration(t)
	ctx := context.Background()

	if err := InitApp(); err != nil {
		fmt.Printf("init fail: %s", err)
		return
	}
	pq, conn, err2 := IntegrationConn(ctx)
	if err2 != nil {
		fmt.Printf("Conn fail: %s", err2)
		return
	}
	defer conn.Release()
	symbols, err := On(pq).ListInstruments(ctx, "binance")
	if err != nil {
		fmt.Printf("list goods fail: %s", err)
		return
	}
	fmt.Printf("loaded %d goods", len(symbols))
}
