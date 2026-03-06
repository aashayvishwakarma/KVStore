.PHONY: proto tidy up down test

proto:
	@mkdir -p gen
	protoc \
		--go_out=./gen --go_opt=paths=source_relative \
		--go-grpc_out=./gen --go-grpc_opt=paths=source_relative \
		proto/kv.proto proto/raft.proto

tidy:
	go mod tidy

up:
	docker compose up --build

down:
	docker compose down -v

test:
	go test ./... -race
