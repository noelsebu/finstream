package aggregator

import (
	"math/big"
	"testing"
	"time"

	"github.com/noelsebu/finstream/consumer/internal/model"
)

func makeEvent(symbol string, price float64, ts time.Time) *model.FinancialEvent {
	return &model.FinancialEvent{
		Symbol:    symbol,
		Price:     big.NewFloat(price),
		Timestamp: ts,
	}
}

func TestAggregation_AvgMinMax(t *testing.T) {
	agg := NewWindowAggregator()
	now := time.Now()

	prices := []float64{100, 200, 300}
	for i, p := range prices {
		agg.Add(makeEvent("BTC-USD", p, now.Add(time.Duration(i)*time.Second)))
	}

	results := agg.GetLatest("BTC-USD")
	if len(results) == 0 {
		t.Fatal("expected aggregations, got none")
	}

	for _, r := range results {
		if r.Window == "10s" {
			if r.AvgPrice != 200.0 {
				t.Errorf("expected avg 200, got %f", r.AvgPrice)
			}
			if r.MinPrice != 100.0 {
				t.Errorf("expected min 100, got %f", r.MinPrice)
			}
			if r.MaxPrice != 300.0 {
				t.Errorf("expected max 300, got %f", r.MaxPrice)
			}
		}
	}
}

func TestAggregation_WindowExpiry(t *testing.T) {
	agg := NewWindowAggregator()
	// Add event 20s in the past — should not appear in 10s window
	past := time.Now().Add(-20 * time.Second)
	agg.Add(makeEvent("ETH-USD", 3000, past))

	results := agg.GetLatest("ETH-USD")
	for _, r := range results {
		if r.Window == "10s" && r.EventCount > 0 {
			t.Errorf("10s window should be empty for old event, got count %d", r.EventCount)
		}
	}
}
