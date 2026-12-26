# connectnats 工程命令兼容入口；推荐使用 Taskfile.yml（task --list）。
# 目标与 Taskfile.yml 等价：fmt-check docs budgets vet lint test race check tools examples vuln。

ifeq ($(OS),Windows_NT)
VETTOOL := bin/connectnats-vet.exe
else
VETTOOL := bin/connectnats-vet
endif

.PHONY: fmt-check docs budgets vet lint test race check tools examples vuln

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "$$out"; echo "gofmt -w needed on the files above" >&2; exit 1; fi

docs:
	go test -run '^TestDocumentationConsistency$$' -count=1 .

budgets:
	go test -run '^TestBenchmarkBudgets$$' -count=1 -v .

vet:
	go vet ./...
	CGO_ENABLED=0 GOARCH=386 go vet .

lint: fmt-check vet
	golangci-lint run ./...

test:
	go test -count=1 -timeout=10m ./...

race:
	go test -race -count=1 -timeout=20m ./...

check: fmt-check docs budgets vet lint test

tools:
	cd tools && go build ./...
	cd tools && go vet ./...
	cd tools && go test -count=1 ./...
	cd tools && golangci-lint run ./...
	mkdir -p bin
	cd tools && go build -o ../$(VETTOOL) ./cmd/connectnats-vet
	go vet -vettool=$(VETTOOL) ./...
	rm -f $(VETTOOL)

examples:
	cd example && go build ./...
	cd example && go vet ./...
	cd example && go test -race -count=1 ./...
	cd example && golangci-lint run ./...
	mkdir -p bin
	cd tools && go build -o ../$(VETTOOL) ./cmd/connectnats-vet
	cd example && go vet -vettool=../$(VETTOOL) ./...
	rm -f $(VETTOOL)

vuln:
	govulncheck ./...
	cd tools && govulncheck ./...
	cd example && govulncheck ./...
