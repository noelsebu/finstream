package processor

import (
	"math/big"
	"testing"
	"time"

	"github.com/noelsebu/finstream/consumer/internal/model"
)

func makeEvent(symbol string, seqID int64, price float64) *model.FinancialEvent {
	return &model.FinancialEvent{
		EventID:    "test-id",
		Symbol:     symbol,
		Price:      big.NewFloat(price),
		Source:     "test",
		Timestamp:  time.Now(),
		SequenceID: seqID,
		EventType:  "PRICE_UPDATE",
	}
}

func TestDeduplication(t *testing.T) {
	p := NewEventProcessor()

	e1 := makeEvent("BTC-USD", 1, 50000)
	_, ok := p.Process(e1)
	if !ok {
		t.Fatal("first event should be processed")
	}

	// Same event again — should be deduplicated
	_, ok = p.Process(e1)
	if ok {
		t.Fatal("duplicate event should be skipped")
	}

	processed, duplicates := p.Stats()
	if processed != 1 {
		t.Errorf("expected 1 processed, got %d", processed)
	}
	if duplicates != 1 {
		t.Errorf("expected 1 duplicate, got %d", duplicates)
	}
}

func TestDeduplication_DifferentSymbols(t *testing.T) {
	p := NewEventProcessor()

	_, ok := p.Process(makeEvent("BTC-USD", 1, 50000))
	if !ok {
		t.Fatal("BTC event should be processed")
	}
	_, ok = p.Process(makeEvent("ETH-USD", 1, 3000))
	if !ok {
		t.Fatal("ETH event with same seqId should be processed (different symbol)")
	}
}

func TestOrdering_OutOfOrderHandled(t *testing.T) {
	p := NewEventProcessor()

	p.Process(makeEvent("BTC-USD", 5, 50000))

	// seqId 3 < 5, should be skipped
	_, ok := p.Process(makeEvent("BTC-USD", 3, 49000))
	if ok {
		t.Fatal("older seqId should be skipped")
	}

	// seqId 6 > 5, should be processed
	_, ok = p.Process(makeEvent("BTC-USD", 6, 51000))
	if !ok {
		t.Fatal("newer seqId should be processed")
	}
}
