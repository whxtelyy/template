SERVICE=trip-service
VERSION ?= dev
PROTOC_VERSION = 3.21.12

.PHONY: run migrate generate test test-integration lint build docker-build

run:
	set -a; \
	[ ! -f .env.example ] || . ./.env.example; \
	[ ! -f .env ] || . ./.env; \
	set +a; \
	go run ./cmd/trip-service

migrate:
	set -a; \
	[ ! -f .env ] || . ./.env; \
	set +a; \
	go tool goose -dir migrations postgres "$$DATABASE_URL" up

generate:
	@test "$$(protoc --version)" = "libprotoc $(PROTOC_VERSION)" || { echo "protoc $(PROTOC_VERSION) is required"; exit 1; }
	go tool oapi-codegen -config config/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	protoc --plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" --plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		-I contracts/proto --go_out=internal/generated --go_opt=paths=source_relative \
		--go_opt=Mpush/v1/push.proto=github.com/whxtelyy/template/internal/generated/push/v1 \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		--go-grpc_opt=Mpush/v1/push.proto=github.com/whxtelyy/template/internal/generated/push/v1 \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
	go generate ./internal/...

test:
	go test -race -coverpkg=./internal/domain/...,./internal/usecase/... -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -n 1

test-integration:
	set -a; \
	[ ! -f .env.example ] || . ./.env.example; \
	[ ! -f .env ] || . ./.env; \
	set +a; \
	DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" go test -race -tags=integration -count=2 ./...

lint:
	go tool golangci-lint run ./...

build:
	go build -ldflags="-X github.com/whxtelyy/template/internal/infra/telemetry.Version=$(VERSION)" -o bin/$(SERVICE) ./cmd/trip-service

docker-build:
	docker build --build-arg VERSION=$(VERSION) -f deploy/Dockerfile -t trip-service:lab4 .
