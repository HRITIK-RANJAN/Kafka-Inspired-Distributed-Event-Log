.PHONY: build test test-short vet fmt demo bench plots report docker-build docker-up docker-down cluster-up cluster-down clean

PYTHON ?= python3

build:
	go build -o bin/ ./cmd/...

## test: every unit and integration test with the race detector (about 1 minute)
test:
	go test -race -count=1 ./...

## test-short: unit tests only (skips the in-process cluster integration tests)
test-short:
	go test -short -count=1 ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

## demo: run every experiment against real processes and write results/REPORT.md
demo: build
	./bin/demo

## bench: repeated measurements (throughput, rebalance, failover) into experiments/*.csv (about 15 minutes)
bench: build
	./bin/bench

## plots: draw the graphs from experiments/*.csv (needs: pip install matplotlib)
plots:
	$(PYTHON) scripts/plot.py

## report: build docs/report/report.pdf (needs pdflatex)
report:
	cd docs/report && pdflatex -interaction=nonstopmode main.tex >/dev/null && pdflatex -interaction=nonstopmode main.tex >/dev/null && mv main.pdf report.pdf

## cluster-up / cluster-down: a local 3-node ownership service + 3 brokers (see scripts/cluster.sh)
cluster-up: build
	scripts/cluster.sh start

cluster-down:
	scripts/cluster.sh stop

docker-build:
	docker build -t kafkalog:latest .

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down -v

clean:
	rm -rf bin data logs run
