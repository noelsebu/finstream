package processor

import (
	"sync"

	"github.com/noelsebu/finstream/consumer/internal/model"
	"github.com/rs/zerolog/log"
)

// EventProcessor deduplicates events by tracking the last seen sequenceId per symbol.
type EventProcessor struct {
	mu          sync.Mutex
	lastSeenSeq map[string]int64
	duplicates  int64
	processed   int64
}

func NewEventProcessor() *EventProcessor {
	return &EventProcessor{lastSeenSeq: make(map[string]int64)}
}

// Process returns (event, true) if the event should be handled, or (nil, false) if duplicate.
func (p *EventProcessor) Process(event *model.FinancialEvent) (*model.FinancialEvent, bool) {
	if event == nil {
		return nil, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	last, seen := p.lastSeenSeq[event.Symbol]
	if seen && event.SequenceID <= last {
		p.duplicates++
		log.Debug().
			Str("symbol", event.Symbol).
			Int64("seqId", event.SequenceID).
			Int64("lastSeen", last).
			Msg("duplicate event skipped")
		return nil, false
	}

	p.lastSeenSeq[event.Symbol] = event.SequenceID
	p.processed++
	return event, true
}

func (p *EventProcessor) Stats() (processed, duplicates int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.processed, p.duplicates
}
