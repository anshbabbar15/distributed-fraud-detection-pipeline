.PHONY: env build up down logs ps clean

# ─── First-time setup ─────────────────────────────────────────────────────────
env:
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		python3 -c "from cryptography.fernet import Fernet; print('AIRFLOW_FERNET_KEY=' + Fernet.generate_key().decode())" >> .env; \
		python3 -c "import secrets; print('AIRFLOW_SECRET_KEY=' + secrets.token_hex(32))" >> .env; \
		echo ".env created. Review and change passwords before proceeding."; \
	else \
		echo ".env already exists. Delete it to regenerate."; \
	fi

# ─── Docker lifecycle ─────────────────────────────────────────────────────────
build:
	docker compose build --no-cache

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

# ─── Full teardown (destroys all volumes) ────────────────────────────────────
clean:
	docker compose down -v --remove-orphans
	docker image rm fraud-detection-pipeline-spark fraud-detection-pipeline-airflow 2>/dev/null || true
