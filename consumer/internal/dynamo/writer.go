package dynamo

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/noelsebu/finstream/consumer/internal/model"
	"github.com/rs/zerolog/log"
)

const (
	TableEvents          = "Events"
	TableAggregations    = "Aggregations"
	TableConsumerOffsets = "ConsumerOffsets"
)

type Writer struct {
	client     *dynamodb.Client
	mu         sync.Mutex
	writeCount int64
}

func NewWriter(client *dynamodb.Client) *Writer {
	return &Writer{client: client}
}

// WriteEvent writes a raw FinancialEvent using conditional put (idempotent).
func (w *Writer) WriteEvent(ctx context.Context, event *model.FinancialEvent) error {
	price, _ := event.Price.Float64()
	sk := fmt.Sprintf("%s#%d", event.Timestamp.Format(time.RFC3339Nano), event.SequenceID)
	ttl := event.Timestamp.Add(1 * time.Hour).Unix()

	item := map[string]types.AttributeValue{
		"symbol":     &types.AttributeValueMemberS{Value: event.Symbol},
		"timestampSeqId": &types.AttributeValueMemberS{Value: sk},
		"eventId":    &types.AttributeValueMemberS{Value: event.EventID},
		"price":      &types.AttributeValueMemberN{Value: fmt.Sprintf("%.8f", price)},
		"source":     &types.AttributeValueMemberS{Value: event.Source},
		"eventType":  &types.AttributeValueMemberS{Value: event.EventType},
		"sequenceId": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", event.SequenceID)},
		"expiresAt":  &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", ttl)},
	}

	_, err := w.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(TableEvents),
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(#sym)"),
		ExpressionAttributeNames: map[string]string{"#sym": "symbol"},
	})
	if err != nil {
		// ConditionalCheckFailedException means duplicate — not an error
		var condErr *types.ConditionalCheckFailedException
		if isType(err, &condErr) {
			log.Debug().Str("eventId", event.EventID).Msg("duplicate event, skipping DynamoDB write")
			return nil
		}
		return fmt.Errorf("PutItem Events: %w", err)
	}

	w.mu.Lock()
	w.writeCount++
	w.mu.Unlock()
	return nil
}

// WriteAggregation writes an aggregation record.
func (w *Writer) WriteAggregation(ctx context.Context, agg *model.Aggregation) error {
	pk := fmt.Sprintf("%s#%s", agg.Symbol, agg.Window)
	sk := agg.WindowEnd.Format(time.RFC3339Nano)
	ttl := agg.WindowEnd.Add(2 * time.Hour).Unix()

	item := map[string]types.AttributeValue{
		"symbolWindow": &types.AttributeValueMemberS{Value: pk},
		"timestamp":    &types.AttributeValueMemberS{Value: sk},
		"avgPrice":     &types.AttributeValueMemberN{Value: fmt.Sprintf("%.8f", agg.AvgPrice)},
		"minPrice":     &types.AttributeValueMemberN{Value: fmt.Sprintf("%.8f", agg.MinPrice)},
		"maxPrice":     &types.AttributeValueMemberN{Value: fmt.Sprintf("%.8f", agg.MaxPrice)},
		"velocity":     &types.AttributeValueMemberN{Value: fmt.Sprintf("%.8f", agg.Velocity)},
		"eventCount":   &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", agg.EventCount)},
		"expiresAt":    &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", ttl)},
	}

	_, err := w.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(TableAggregations),
		Item:      item,
	})
	return err
}

// UpdateOffset records the last processed sequenceId for a partition.
func (w *Writer) UpdateOffset(ctx context.Context, partitionID string, lastSeqID int64) error {
	_, err := w.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(TableConsumerOffsets),
		Item: map[string]types.AttributeValue{
			"partitionId":    &types.AttributeValueMemberS{Value: partitionID},
			"lastSequenceId": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", lastSeqID)},
			"lastUpdated":    &types.AttributeValueMemberS{Value: time.Now().Format(time.RFC3339)},
		},
	})
	return err
}

func (w *Writer) WriteCount() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeCount
}

// isType is a helper that checks if err (or any wrapped error) matches target's type.
func isType[T error](err error, target *T) bool {
	cur := err
	for cur != nil {
		if t, ok := cur.(T); ok {
			*target = t
			return true
		}
		type unwrapper interface{ Unwrap() error }
		if u, ok := cur.(unwrapper); ok {
			cur = u.Unwrap()
		} else {
			break
		}
	}
	return false
}
