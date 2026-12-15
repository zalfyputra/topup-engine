.PHONY: up down test e2e fault-supplier heal-supplier

up:
	test -f .env || cp .env.example .env
	docker-compose up -d --build

down:
	docker-compose down

test:
	go test ./...

e2e:
	go test -tags e2e ./e2e/...

fault-supplier:
	curl -X POST localhost:9002/admin/faults -d '{"error_rate":1}'

heal-supplier:
	curl -X POST localhost:9002/admin/faults -d '{"error_rate":0}'
