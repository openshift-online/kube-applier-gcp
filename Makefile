BINARY ?= kube-applier-gcp
IMAGE  ?= kube-applier-gcp
TAG    ?= latest

.PHONY: build test vet chart-test image clean kind-setup emulator run-local

build:
	go build -o $(BINARY) .

test:
	go test ./... -count=1

vet:
	go vet ./...

chart-test:
	REQUIRE_HELM=1 go test ./internal/charttest/ -count=1

image:
	docker build -t $(IMAGE):$(TAG) .

kind-setup:
	./hack/setup-kind.sh

emulator:
	./hack/start-emulator.sh

run-local:
	./hack/run-local.sh

clean:
	rm -f $(BINARY)
