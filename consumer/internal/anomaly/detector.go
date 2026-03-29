package anomaly

import (
	"math"
	"sync"
	"time"

	"github.com/noelsebu/finstream/consumer/internal/model"
)

const rollingWindow = 100

type symbolStats struct {
	prices []float64
}

func (s *symbolStats) add(price float64) {
	s.prices = append(s.prices, price)
	if len(s.prices) > rollingWindow {
		s.prices = s.prices[1:]
	}
}

func (s *symbolStats) meanAndStddev() (mean, stddev float64) {
	n := float64(len(s.prices))
	if n == 0 {
		return 0, 0
	}
	for _, p := range s.prices {
		mean += p
	}
	mean /= n
	for _, p := range s.prices {
		diff := p - mean
		stddev += diff * diff
	}
	stddev = math.Sqrt(stddev / n)
	return
}

// Detector flags events where |price - mean| > 2*stddev.
type Detector struct {
	mu        sync.Mutex
	stats     map[string]*symbolStats
	detected  int64
}

func NewDetector() *Detector {
	return &Detector{stats: make(map[string]*symbolStats)}
}

// Check adds the event's price to rolling history and returns an AnomalyAlert if anomalous.
func (d *Detector) Check(event *model.FinancialEvent) *model.AnomalyAlert {
	price, _ := event.Price.Float64()

	d.mu.Lock()
	defer d.mu.Unlock()

	s, ok := d.stats[event.Symbol]
	if !ok {
		s = &symbolStats{}
		d.stats[event.Symbol] = s
	}

	mean, stddev := s.meanAndStddev()
	s.add(price)

	// Need at least 10 samples before flagging
	if len(s.prices) < 10 || stddev == 0 {
		return nil
	}

	deviation := math.Abs(price - mean)
	if deviation > 2*stddev {
		d.detected++
		severity := "MEDIUM"
		if deviation > 3*stddev {
			severity = "HIGH"
		}
		return &model.AnomalyAlert{
			Symbol:       event.Symbol,
			ExpectedLow:  mean - 2*stddev,
			ExpectedHigh: mean + 2*stddev,
			ActualPrice:  price,
			Severity:     severity,
			DetectedAt:   time.Now(),
		}
	}
	return nil
}

func (d *Detector) TotalDetected() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.detected
}
