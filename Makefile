.PHONY: up down logs ps backend-test runner-test frontend-build lint seed

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

runner-test:
	cd runner && ../.venv/bin/python -m pytest -q

backend-test:
	cd backend && ../.venv/bin/python -m pytest -q

frontend-build:
	cd frontend && pnpm install && pnpm build

lint:
	.venv/bin/python -m ruff check backend runner 2>/dev/null || true
	cd frontend && pnpm lint 2>/dev/null || true
