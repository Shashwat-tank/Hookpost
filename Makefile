DB ?= postgres://postgres:postgres@localhost:5432/hookpost_test?sslmode=disable

.PHONY: run test test-unit lint docker
run: ## run locally against $$DATABASE_URL in demo mode
	DEMO_MODE=true ALLOW_PRIVATE_WEBHOOKS=true go run ./cmd/hookpost

test: ## full suite including Postgres integration tests
	TEST_DATABASE_URL=$(DB) go test -p 1 -race -count=1 ./...

test-unit: ## tests that need no database
	go test -race ./...

lint:
	gofmt -l . | (! grep .)
	go vet ./...

docker:
	docker compose up --build
