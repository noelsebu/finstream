package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/noelsebu/finstream/consumer/internal/aggregator"
	"github.com/noelsebu/finstream/consumer/internal/anomaly"
	"github.com/noelsebu/finstream/consumer/internal/dynamo"
	"github.com/noelsebu/finstream/consumer/internal/model"
	"github.com/noelsebu/finstream/consumer/internal/processor"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

var (
	sseRegister   = make(chan chan string, 64)
	sseUnregister = make(chan chan string, 64)
	sseBroadcast  = make(chan string, 512)
)

// anomalyStore is a bounded ring buffer of recent anomaly alerts.
type anomalyStore struct {
	mu      sync.Mutex
	recent  []*model.AnomalyAlert
	maxSize int
}

func newAnomalyStore(max int) *anomalyStore { return &anomalyStore{maxSize: max} }

func (s *anomalyStore) add(a *model.AnomalyAlert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recent = append(s.recent, a)
	if len(s.recent) > s.maxSize {
		s.recent = s.recent[len(s.recent)-s.maxSize:]
	}
}

func (s *anomalyStore) all() []*model.AnomalyAlert {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*model.AnomalyAlert, len(s.recent))
	copy(out, s.recent)
	return out
}

func main() {
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr})

	dynamoEndpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if dynamoEndpoint == "" {
		dynamoEndpoint = "http://localhost:8000"
	}

	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("dummy", "dummy", "")),
		config.WithEndpointResolverWithOptions(aws.EndpointResolverWithOptionsFunc(
			func(service, region string, options ...interface{}) (aws.Endpoint, error) {
				return aws.Endpoint{URL: dynamoEndpoint}, nil
			},
		)),
	)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to load AWS config")
	}

	dynamoClient := dynamodb.NewFromConfig(cfg)
	proc := processor.NewEventProcessor()
	agg := aggregator.NewWindowAggregator()
	det := anomaly.NewDetector()
	writer := dynamo.NewWriter(dynamoClient)
	alerts := newAnomalyStore(100)

	var avgLatencyMs atomic.Int64
	var lastSeqID atomic.Int64

	go sseDispatcher()

	r := chi.NewRouter()
	r.Use(middleware.Logger)

	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "UP"})
	})

	r.Get("/stats", func(w http.ResponseWriter, r *http.Request) {
		processed, duplicates := proc.Stats()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"eventsProcessed":     processed,
			"duplicatesSkipped":   duplicates,
			"anomaliesDetected":   det.TotalDetected(),
			"avgProcessLatencyMs": avgLatencyMs.Load(),
			"dynamoWrites":        writer.WriteCount(),
		})
	})

	// GET /aggregations?symbol=BTC-USD  (omit param for all symbols)
	r.Get("/aggregations", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if sym := r.URL.Query().Get("symbol"); sym != "" {
			json.NewEncoder(w).Encode(agg.GetLatest(sym))
		} else {
			json.NewEncoder(w).Encode(agg.GetAll())
		}
	})

	// GET /anomalies — last 100 alerts
	r.Get("/anomalies", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(alerts.all())
	})

	r.Post("/events", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		var events []model.FinancialEvent
		if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}

		ctx := r.Context()
		for i := range events {
			ev := &events[i]
			processed, ok := proc.Process(ev)
			if !ok {
				continue
			}

			// Sliding-window aggregations → persist each to DynamoDB
			for _, a := range agg.Add(processed) {
				if err := writer.WriteAggregation(ctx, a); err != nil {
					log.Error().Err(err).Str("symbol", a.Symbol).Msg("aggregation write failed")
				}
			}

			// Anomaly detection
			alert := det.Check(processed)

			// Raw event → DynamoDB (conditional put, idempotent)
			if err := writer.WriteEvent(ctx, processed); err != nil {
				log.Error().Err(err).Str("eventId", processed.EventID).Msg("DynamoDB write failed")
			}

			// Advance consumer offset
			if processed.SequenceID > lastSeqID.Load() {
				lastSeqID.Store(processed.SequenceID)
				if err := writer.UpdateOffset(ctx, "consumer-0", processed.SequenceID); err != nil {
					log.Error().Err(err).Msg("offset update failed")
				}
			}

			// SSE broadcast
			payload, _ := json.Marshal(processed)
			select {
			case sseBroadcast <- string(payload):
			default:
			}

			if alert != nil {
				alerts.add(alert)
				alertPayload, _ := json.Marshal(alert)
				select {
				case sseBroadcast <- string(alertPayload):
				default:
				}
				log.Warn().
					Str("symbol", alert.Symbol).
					Str("severity", alert.Severity).
					Float64("actual", alert.ActualPrice).
					Msg("anomaly detected")
			}
		}

		latency := time.Since(start).Milliseconds()
		avgLatencyMs.Store(latency)

		w.WriteHeader(http.StatusNoContent)
	})

	r.Get("/events/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		ch := make(chan string, 64)
		sseRegister <- ch
		defer func() {
			sseUnregister <- ch
			close(ch)
		}()

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		for {
			select {
			case msg, open := <-ch:
				if !open {
					return
				}
				fmt.Fprintf(w, "data: %s\n\n", msg)
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	})

	addr := ":8081"
	log.Info().Str("addr", addr).Msg("consumer starting")
	if err := http.ListenAndServe(addr, r); err != nil {
		log.Fatal().Err(err).Msg("server failed")
	}
}

func sseDispatcher() {
	clients := make(map[chan string]struct{})
	for {
		select {
		case ch := <-sseRegister:
			clients[ch] = struct{}{}
		case ch := <-sseUnregister:
			delete(clients, ch)
		case msg := <-sseBroadcast:
			for ch := range clients {
				select {
				case ch <- msg:
				default:
					// slow client — drop and unregister
					delete(clients, ch)
				}
			}
		}
	}
}
