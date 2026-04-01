package aggregator

import (
	"sync"
	"time"

	"github.com/noelsebu/finstream/consumer/internal/model"
)

type windowEntry struct {
	price float64
	ts    time.Time
}

type symbolWindow struct {
	entries []windowEntry
}

func (w *symbolWindow) add(price float64, ts time.Time) {
	w.entries = append(w.entries, windowEntry{price: price, ts: ts})
}

func (w *symbolWindow) prune(cutoff time.Time) {
	i := 0
	for i < len(w.entries) && w.entries[i].ts.Before(cutoff) {
		i++
	}
	w.entries = w.entries[i:]
}

func (w *symbolWindow) aggregate(symbol, windowName string, start, end time.Time) *model.Aggregation {
	if len(w.entries) == 0 {
		return nil
	}
	sum, min, max := 0.0, w.entries[0].price, w.entries[0].price
	for _, e := range w.entries {
		sum += e.price
		if e.price < min {
			min = e.price
		}
		if e.price > max {
			max = e.price
		}
	}
	avg := sum / float64(len(w.entries))

	// velocity: Δprice / Δtime(seconds)
	velocity := 0.0
	n := len(w.entries)
	if n > 1 {
		dt := w.entries[n-1].ts.Sub(w.entries[0].ts).Seconds()
		if dt > 0 {
			velocity = (w.entries[n-1].price - w.entries[0].price) / dt
		}
	}

	return &model.Aggregation{
		Symbol:      symbol,
		Window:      windowName,
		AvgPrice:    avg,
		MinPrice:    min,
		MaxPrice:    max,
		Velocity:    velocity,
		EventCount:  len(w.entries),
		WindowStart: start,
		WindowEnd:   end,
	}
}

// WindowAggregator maintains sliding windows (10s, 30s, 60s) per symbol.
type WindowAggregator struct {
	mu      sync.Mutex
	windows map[string]*symbolWindow // key: "symbol#window"
}

func NewWindowAggregator() *WindowAggregator {
	return &WindowAggregator{windows: make(map[string]*symbolWindow)}
}

var windowDurations = map[string]time.Duration{
	"10s": 10 * time.Second,
	"30s": 30 * time.Second,
	"60s": 60 * time.Second,
}

func (a *WindowAggregator) Add(event *model.FinancialEvent) []*model.Aggregation {
	price, _ := event.Price.Float64()

	a.mu.Lock()
	defer a.mu.Unlock()

	now := event.Timestamp
	var results []*model.Aggregation

	for windowName, dur := range windowDurations {
		key := event.Symbol + "#" + windowName
		w, ok := a.windows[key]
		if !ok {
			w = &symbolWindow{}
			a.windows[key] = w
		}
		w.add(price, now)
		w.prune(now.Add(-dur))
		agg := w.aggregate(event.Symbol, windowName, now.Add(-dur), now)
		if agg != nil {
			results = append(results, agg)
		}
	}
	return results
}

// GetLatest returns current aggregations for a symbol without adding a new event.
func (a *WindowAggregator) GetLatest(symbol string) []*model.Aggregation {
	a.mu.Lock()
	defer a.mu.Unlock()

	now := time.Now()
	var results []*model.Aggregation
	for windowName, dur := range windowDurations {
		key := symbol + "#" + windowName
		w, ok := a.windows[key]
		if !ok {
			continue
		}
		w.prune(now.Add(-dur))
		agg := w.aggregate(symbol, windowName, now.Add(-dur), now)
		if agg != nil {
			results = append(results, agg)
		}
	}
	return results
}

// GetAll returns the latest aggregations for every tracked symbol.
func (a *WindowAggregator) GetAll() map[string][]*model.Aggregation {
	a.mu.Lock()
	defer a.mu.Unlock()

	now := time.Now()
	symbols := make(map[string]struct{})
	for key := range a.windows {
		// key is "SYMBOL#windowName" — extract symbol
		for windowName := range windowDurations {
			sym := key[:len(key)-len("#"+windowName)]
			symbols[sym] = struct{}{}
		}
	}

	out := make(map[string][]*model.Aggregation, len(symbols))
	for sym := range symbols {
		var results []*model.Aggregation
		for windowName, dur := range windowDurations {
			key := sym + "#" + windowName
			w, ok := a.windows[key]
			if !ok {
				continue
			}
			w.prune(now.Add(-dur))
			agg := w.aggregate(sym, windowName, now.Add(-dur), now)
			if agg != nil {
				results = append(results, agg)
			}
		}
		if len(results) > 0 {
			out[sym] = results
		}
	}
	return out
}
