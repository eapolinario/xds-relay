export SERVICE_NAME=xds-relay

.PHONY: setup
setup:
	mkdir -p ./bin

.PHONY: compile
compile: setup  ## Compiles the binary
	go build -o ./bin/${SERVICE_NAME}

.PHONY: install
install: ## Installs dependencies
	go mod vendor

.PHONY: unit
unit: ## Run all unit tests with coverage report
	go test -v -cover ./...

.PHONY: integration-tests
integration-tests: compile compile-validator-tool  ## Run integration tests
	go test -mod=readonly -tags integration -count=1 -timeout=2m -v ./integration/

.PHONY: e2e-tests
E2E_TEST_TIMEOUT ?= 8m
e2e-tests: compile ## Run e2e tests
	RAPID_CHECKS=$${RAPID_CHECKS:-5} go test -mod=readonly -parallel 1 -tags end2end,docker \
		-count=1 -timeout=$(E2E_TEST_TIMEOUT) -v ./integration/

.PHONY: compile-protos
compile-protos: ## Compile proto files
	./scripts/generate-api-protos.sh

.PHONY: compile-validator-tool
compile-validator-tool: setup  ## Compiles configuration validator tool
	go build -o ./bin/configuration-validator $$(go list ./tools/configuration-validator)

.PHONY: build-e2e-tests-docker-image
build-e2e-tests-docker-image: ## Build docker image for use in e2e tests
	docker build --tag xds-relay-e2e - < Dockerfile-e2e-tests

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run

.PHONY: build-example-management-server
build-example-management-server: compile  ## Build example management server
	go build -o ./bin/example-management-server example/main.go

# Absolutely awesome: http://marmelab.com/blog/2016/02/29/auto-documented-makefile.html
help:
	@grep -E '^[[:alnum:]-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := compile
