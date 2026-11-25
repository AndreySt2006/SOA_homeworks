up:
	docker compose up -d --build

test:
	docker compose --profile test run --rm --build tests

unit:
	cd services/producer && python -m pytest -q tests
	cd services/aggregator && python -m pytest -q tests

down:
	docker compose down -v
