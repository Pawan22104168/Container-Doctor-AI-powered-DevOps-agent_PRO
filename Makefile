# Container Doctor — Team Edition Makefile
# Simplify daily operations for DevOps teams.

.PHONY: up down logs ps restart test-error health

# --- TEAM EDITION COMMANDS ---
# Start the entire stack in the background
up:
	sudo docker compose up --build -d

# Stop and remove all containers
down:
	sudo docker compose down

# --- INDIVIDUAL EDITION COMMANDS (Slack/Local) ---
# Start the system with local interactivity
start:
	sudo docker compose up --build -d
	@echo "Individual mode starting... use 'make ngrok' for Slack"

# Start ngrok tunnel for Slack (Requires pyngrok or local ngrok)
ngrok:
	@echo "Starting Slack Tunnel..."
	ngrok http 8080

# --- UTILS ---
logs:
	sudo docker compose logs -f container_doctor

diag:
	@echo "--- HOST AUDIT ---"
	ls -la /var/run/docker.sock
	@echo "--- AGENT LOGS ---"
	sudo docker logs container_doctor | tail -n 50

test-error:
	sudo docker exec web /bin/sh -c "echo 'ERROR: database connection fail' > /proc/1/fd/2"

health:
	curl http://localhost:8080/api/health
