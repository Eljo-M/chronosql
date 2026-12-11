.PHONY: build test race bench demo clean vet

BINARY := bin/chronosql
BENCH_BIN := bin/bench

build:
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/chronosql
	go build -o $(BENCH_BIN) ./cmd/bench

test:
	go test -v -count=1 ./...

race:
	go test -v -race -count=1 ./...

vet:
	go vet ./...

bench:
	go run ./cmd/bench

demo:
	go run ./cmd/chronosql --demo

clean:
	rm -rf bin/ chronosql bench data/ coverage.txt
