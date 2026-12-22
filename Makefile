.PHONY: test fuzz bench lint vuln

test: ## run all tests; needs Docker
	go test -race ./...

fuzz: ## look for a sequence of requests that breaks a limit
	go test -run '^$$' -fuzzminimizetime 1s -fuzz FuzzGCRA -fuzztime 1m .
	go test -run '^$$' -fuzzminimizetime 1s -fuzz FuzzLease -fuzztime 1m .

bench:
	go test -run '^$$' -bench . -benchmem ./...

lint:
	docker run --rm -v "$(CURDIR)":/src:ro -v "$$(go env GOMODCACHE)":/go/pkg/mod:ro -w /src \
		golangci/golangci-lint:v2.16.0 golangci-lint run ./...

vuln: ## look for known vulnerabilities in the code and its dependencies
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
