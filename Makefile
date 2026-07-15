DB_URL=postgres://postgres:postgres@host.docker.internal:5432/audit?sslmode=disable

up:
	docker compose up -d

down:
	docker compose down

migrate-up:
	docker run --rm \
		-v ${PWD}/migrations:/migrations \
		migrate/migrate:v4.17.1 \
		-path=/migrations \
		-database "$(DB_URL)" \
		up

migrate-down:
	docker run --rm \
		-v ${PWD}/migrations:/migrations \
		migrate/migrate:v4.17.1 \
		-path=/migrations \
		-database "$(DB_URL)" \
		down 1

migrate-version:
	docker run --rm \
		-v ${PWD}/migrations:/migrations \
		migrate/migrate:v4.17.1 \
		-path=/migrations \
		-database "$(DB_URL)" \
		version

test:
	go test ./...

test-integration:
	go test -tags=integration -timeout=5m ./...

# Regenerate the OpenAPI spec in docs/ from the @-annotations in the code.
# Requires: go install github.com/swaggo/swag/cmd/swag@latest
swagger:
	swag init -g cmd/api/main.go -o docs