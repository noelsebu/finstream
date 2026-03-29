package model

import (
	"math/big"
	"time"
)

type FinancialEvent struct {
	EventID    string     `json:"eventId"`
	Symbol     string     `json:"symbol"`
	Price      *big.Float `json:"price"`
	Volume     *big.Float `json:"volume,omitempty"`
	Source     string     `json:"source"`
	Timestamp  time.Time  `json:"timestamp"`
	SequenceID int64      `json:"sequenceId"`
	EventType  string     `json:"eventType"`
}

type AnomalyAlert struct {
	Symbol        string    `json:"symbol"`
	ExpectedLow   float64   `json:"expectedLow"`
	ExpectedHigh  float64   `json:"expectedHigh"`
	ActualPrice   float64   `json:"actualPrice"`
	Severity      string    `json:"severity"`
	DetectedAt    time.Time `json:"detectedAt"`
}

type Aggregation struct {
	Symbol      string    `json:"symbol"`
	Window      string    `json:"window"` // "10s", "30s", "60s"
	AvgPrice    float64   `json:"avgPrice"`
	MinPrice    float64   `json:"minPrice"`
	MaxPrice    float64   `json:"maxPrice"`
	Velocity    float64   `json:"velocity"` // Δprice/Δtime
	EventCount  int       `json:"eventCount"`
	WindowStart time.Time `json:"windowStart"`
	WindowEnd   time.Time `json:"windowEnd"`
}
