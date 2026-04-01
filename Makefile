.PHONY: build test run docker-up docker-down loadtest seed clean

build:
	./gradlew build
	cd consumer && go build ./...

test:
	./gradlew test
	cd consumer && go test ./...

run:
	docker compose up -d dynamodb dynamodb-init
	./gradlew :producer:run &
	(cd consumer && go run ./cmd/consumer) &
	./gradlew :dashboard:run

seed:
	DYNAMODB_ENDPOINT=http://localhost:8000 bash scripts/dynamodb-seed.sh

docker-up:
	docker compose up -d

docker-down:
	docker compose down

loadtest:
	cd loadtest && bash run.sh

clean:
	./gradlew clean
	cd consumer && go clean ./...
	docker compose down -v
