.PHONY: up down test e2e fault-supplier heal-supplier

up:
	test -f .env || cp .env.example .env
	docker-compose up -d --build

down:
	docker-compose down

test:
	go test ./...

# Leaves the stack on the e2e overlay; run `make up` to restore the defaults.
e2e:
	test -f .env || cp .env.example .env
	docker-compose -f docker-compose.yml -f docker-compose.e2e.yml up -d --build --wait
	go test -tags e2e ./e2e/... -v -count=1

fault-supplier:
	curl -X POST localhost:9002/admin/faults -d '{"error_rate":1}'

heal-supplier:
	curl -X POST localhost:9002/admin/faults -d '{"error_rate":0}'
