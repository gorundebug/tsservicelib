.PHONY: install build typecheck lint format format-check test coverage event-loop-stress check clean docker-build docker-test

DOCKER_TARGET ?= test
DOCKER_TEST_FILES ?= dist-test/test/**/*.test.js

install:
	corepack pnpm install --frozen-lockfile

build:
	corepack pnpm build

typecheck:
	corepack pnpm typecheck

lint:
	corepack pnpm lint

format:
	corepack pnpm format

format-check:
	corepack pnpm format:check

test:
	corepack pnpm test

coverage:
	corepack pnpm test:coverage

event-loop-stress:
	corepack pnpm test:event-loop-stress

check:
	corepack pnpm check

clean:
	corepack pnpm clean

docker-build:
	docker build \
		--build-arg "DEPENDENCY_DOCKER_REGISTRY=$${DEPENDENCY_DOCKER_REGISTRY:-docker.io}" \
		--build-arg "NPM_CONFIG_REGISTRY=$${NPM_CONFIG_REGISTRY:-https://registry.npmjs.org/}" \
		--build-arg "TEST_FILES=$(DOCKER_TEST_FILES)" \
		--target "$(DOCKER_TARGET)" --tag tsservicelib-test .

docker-test:
	$(MAKE) docker-build DOCKER_TARGET=unit-test
