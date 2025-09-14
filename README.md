# MVP - Freqtrade 5m (Central Fetch) - Local Docker Compose

This minimal setup spins up:
- Redpanda (Kafka)
- Ingestor (simulated 1m candles → Kafka)
- Flink (1m → 5m-closed windows)
- Feature API (EMA/RSI in-memory from 5m-closed)
- Freqtrade (merges external features)

## Run
```bash
docker compose up -d --build
docker compose logs -f ingestor
docker compose logs -f flink-submit
docker compose logs -f feature-api
docker compose logs -f freqtrade
```
