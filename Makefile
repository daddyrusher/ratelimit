MODULES := . grpclimit cmd/demo
each = @set -e; for m in $(MODULES); do echo "== $$m"; (cd $$m && $(1)); done

.PHONY: test tidy fuzz bench lint vuln generate image e2e up down capacity alerts

test: ## run all tests; needs Docker
	$(call each,go test -race -count=1 ./...)

tidy: ## check that go.mod and go.sum are complete
	$(call each,go mod tidy -diff)

fuzz: ## look for a sequence of requests that breaks a limit
	go test -run '^$$' -fuzzminimizetime 1s -fuzz FuzzGCRA -fuzztime 1m .
	go test -run '^$$' -fuzzminimizetime 1s -fuzz FuzzLease -fuzztime 1m .

bench:
	go test -run '^$$' -bench . -benchmem .

lint:
	docker run --rm -v "$(CURDIR)":/src:ro -v "$$(go env GOMODCACHE)":/go/pkg/mod:ro -w /src \
		golangci/golangci-lint:v2.16.0 sh -ec 'for m in $(MODULES); do echo "== $$m"; (cd $$m && golangci-lint run ./...); done'

vuln: ## look for known vulnerabilities in the code and its dependencies
	$(call each,go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...)

generate: ## generate the gRPC code of the demo; needs Docker
	cd cmd/demo/quotes && go generate .

image:
	docker build -t ratelimit-demo:dev .

# On a Mac: make e2e CLUSTER=apple
export CLUSTER ?= kind

e2e: ## check the limits in a Kubernetes cluster
	./deploy/k8s/e2e.sh

up: ## a cluster with the demo, Prometheus and Grafana
	./deploy/k8s/e2e.sh up

down: ## delete that cluster
	./deploy/k8s/e2e.sh down

capacity: ## look for the limits of the demo in the cluster of "make up"
	./load/capacity.sh

alerts: ## test the alerts
	docker run --rm -v "$(CURDIR)/deploy/k8s/overlays/observability":/w:ro -w /w --entrypoint promtool \
		prom/prometheus:v3.17.0 test rules alerts_test.yaml
