.PHONY: install build typecheck lint format format-check test coverage event-loop-stress check clean docker-build docker-test test-postgresql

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

# Storage adapters against a disposable PostgreSQL. The server and its network
# belong to this run and are removed when it ends.
POSTGRES_IMAGE ?= $(or $(DEPENDENCY_DOCKER_REGISTRY),docker.io)/library/postgres:16.4-bookworm

test-postgresql:
	$(MAKE) docker-build DOCKER_TARGET=build
	@run=tsservicelib-postgresql-$$$$; \
	trap 'docker rm -f $$run >/dev/null 2>&1; docker network rm $$run >/dev/null 2>&1' EXIT; \
	docker network create $$run >/dev/null && \
	docker run -d --name $$run --network $$run -e POSTGRES_PASSWORD=test "$(POSTGRES_IMAGE)" >/dev/null && \
	for attempt in $$(seq 60); do \
		docker exec $$run pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break; sleep 1; \
	done && \
	docker run --rm --network $$run \
		-e "SA_QUERY_TEST_POSTGRES_DSN=postgresql://postgres:test@$$run:5432/postgres" \
		tsservicelib-test sh -c 'pnpm exec tsc --build tsconfig.test.json && \
			node --test --test-concurrency=1 --enable-source-maps \
				dist-test/test/transaction-postgresql.test.js test/query-postgresql.integration.mjs'
