# Everything runs on this machine. Needs Go 1.27 and Docker.
export NINELIVES_DB ?= postgres://ninelives:ninelives@127.0.0.1:55432/ninelives
PG ?= ninelives-pg

.PHONY: db db-stop demo test killtest soak restart results report lint

db: ## start Postgres, or start it again
	@docker start $(PG) >/dev/null 2>&1 || docker run -d --name $(PG) -p 127.0.0.1:55432:5432 \
	  -e POSTGRES_USER=ninelives -e POSTGRES_PASSWORD=ninelives postgres:17-alpine >/dev/null
	@for i in $$(seq 60); do docker exec $(PG) pg_isready -h 127.0.0.1 -U ninelives >/dev/null 2>&1 && echo "database ready" && exit 0; sleep 0.5; done; \
	  echo "database did not start"; exit 1

db-stop: ## remove Postgres and its data
	docker rm -f $(PG)

demo:
	go run ./cmd/killtest demo

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l .; exit 1)
	go vet ./...

test:
	go test -race ./...

killtest:
	go run ./cmd/killtest run

soak:
	go run ./cmd/killtest soak -jobs 200

restart:
	go run ./cmd/killtest soak -jobs 200 -restart "docker restart -t 1 $(PG)"

results: ## the numbers in the README; takes a few minutes
	go run ./cmd/killtest run -rounds 10 -out results/kill.jsonl
	go run ./cmd/killtest soak -jobs 1000 -out results/soak.jsonl
	go run ./cmd/killtest soak -jobs 400 -restart "docker restart -t 1 $(PG)" -out results/restart.jsonl
	$(MAKE) report

report: ## put the tables from results/ into the README
	go run ./cmd/killtest report results/kill.jsonl results/soak.jsonl results/restart.jsonl > /tmp/ninelives-tables.md
	awk '/<!-- results:end -->/{skip=0} !skip{print} /<!-- results:start -->/{while((getline l < "/tmp/ninelives-tables.md")>0) print l; skip=1}' README.md > /tmp/ninelives-readme.md
	cp /tmp/ninelives-readme.md README.md
