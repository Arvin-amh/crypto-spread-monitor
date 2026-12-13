# Crypto Spread Monitor with Prometheus and Grafana

A FastAPI service compares market quotes, calculates a spread, exposes health and Prometheus metrics, and layers a Grafana dashboard on top of the results.

## What it does

- Fetches market quotes from Wallex and Nobitex and computes their price spread for configured pairs.
- Tracks latest and historical samples and exposes health, readiness, configuration, and Prometheus metrics endpoints.
- Uses a threshold and rearm hysteresis to avoid repeated alerts from the same crossing.
- Provides Prometheus scrape configuration and an importable Grafana dashboard for inspecting the collected metrics.

## Repository contents

- `FastAPI-Service/` — Application code and Python requirements.
- `Prometheus-Server/prometheus.yml` — Metrics scrape configuration.
- `Grafana-Dashboard/` — Dashboard JSON and an example export.
- `Report&Screenshots.pdf` — Configuration and demonstration screenshots.

## Run or reproduce

Install the dependencies from `FastAPI-Service/requirements.txt` and run `uvicorn main:app --host 127.0.0.1 --port 8000` from that directory. Check `/healthz`, `/latest`, and `/metrics`. Use the included scrape configuration with your local Prometheus, then import the dashboard into Grafana and select the corresponding Prometheus data source.

## Notes

Market data depends on upstream services. The repository is a monitoring demonstration and the report captures the recorded run.
