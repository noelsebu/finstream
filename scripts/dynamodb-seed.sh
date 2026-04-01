#!/bin/sh
# Optional seed script — inserts sample events for local dev/testing.
# Usage: ./scripts/dynamodb-seed.sh

ENDPOINT="${DYNAMODB_ENDPOINT:-http://localhost:8000}"
AWS="aws --endpoint-url $ENDPOINT"

NOW=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

seed_event() {
  SYMBOL=$1
  PRICE=$2
  SEQ=$3
  TYPE=$4

  $AWS dynamodb put-item \
    --table-name Events \
    --item "{
      \"symbol\":         {\"S\": \"$SYMBOL\"},
      \"timestampSeqId\": {\"S\": \"${NOW}#${SEQ}\"},
      \"eventId\":        {\"S\": \"seed-$SYMBOL-$SEQ\"},
      \"price\":          {\"N\": \"$PRICE\"},
      \"source\":         {\"S\": \"seed\"},
      \"eventType\":      {\"S\": \"$TYPE\"},
      \"sequenceId\":     {\"N\": \"$SEQ\"},
      \"expiresAt\":      {\"N\": \"9999999999\"}
    }" 2>/dev/null || true
}

echo ">>> Seeding Events..."
seed_event "BTC-USD"  "65000.00" "1" "CRYPTO_PRICE"
seed_event "ETH-USD"  "3200.00"  "2" "CRYPTO_PRICE"
seed_event "SOL-USD"  "140.00"   "3" "CRYPTO_PRICE"
seed_event "EUR-USD"  "1.08"     "4" "FX_RATE"
seed_event "EUR-GBP"  "0.85"     "5" "FX_RATE"

echo ">>> Seeding Aggregations..."
$AWS dynamodb put-item \
  --table-name Aggregations \
  --item "{
    \"symbolWindow\": {\"S\": \"BTC-USD#60s\"},
    \"timestamp\":    {\"S\": \"$NOW\"},
    \"avgPrice\":     {\"N\": \"65000.00\"},
    \"minPrice\":     {\"N\": \"64800.00\"},
    \"maxPrice\":     {\"N\": \"65200.00\"},
    \"velocity\":     {\"N\": \"0.55\"},
    \"eventCount\":   {\"N\": \"6\"},
    \"expiresAt\":    {\"N\": \"9999999999\"}
  }" 2>/dev/null || true

echo ">>> Seed complete."
