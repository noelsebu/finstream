package anomaly

import (
	"math/big"
	"testing"
	"time"

	"github.com/noelsebu/finstream/consumer/internal/model"
)

func makeEvent(symbol string, price float64) *model.FinancialEvent {
	return &model.FinancialEvent{
		Symbol:    symbol,
		Price:     big.NewFloat(price),
		Timestamp: time.Now(),
	}
}

func TestAnomalyDetector_NoAlertOnNormalPrices(t *testing.T) {
	d := NewDetector()
	for i := 0; i < 20; i++ {
		alert := d.Check(makeEvent("BTC-USD", 50000+float64(i*10)))
		if alert != nil {
			t.Fatalf("unexpected anomaly alert on normal prices: %+v", alert)
		}
	}
}

func TestAnomalyDetector_AlertOnSpike(t *testing.T) {
	d := NewDetector()
	// Seed stable prices
	for i := 0; i < 50; i++ {
		d.Check(makeEvent("BTC-USD", 50000))
	}
	// Inject a major spike
	alert := d.Check(makeEvent("BTC-USD", 999999))
	if alert == nil {
		t.Fatal("expected anomaly alert on price spike")
	}
	if alert.Symbol != "BTC-USD" {
		t.Errorf("expected symbol BTC-USD, got %s", alert.Symbol)
	}
	if alert.Severity == "" {
		t.Error("severity should not be empty")
	}
}

func TestAnomalyDetector_NeedsSamples(t *testing.T) {
	d := NewDetector()
	// Not enough samples — no alert even on spike
	alert := d.Check(makeEvent("ETH-USD", 999999))
	if alert != nil {
		t.Fatal("should not alert with < 10 samples")
	}
}
