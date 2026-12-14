# sing-box 1.15 Mock API

Standalone mock server specification for the **sing-box 1.15 (`testing`)** native API service (`"type": "api"`, `daemon.StartedService`, `apiVersion = 5`).

See [docs/README.md](./docs/README.md) for the complete component specifications, behavior definitions, usage guide, and verification criteria.

## Quickstart

```bash
# Run directly (defaults: 127.0.0.1:9091, scenario=full, live simulation)
go run ./cmd/sing-box-mock-api

# Build binary
go build -o sing-box-mock-api ./cmd/sing-box-mock-api

# Deterministic E2E / CI mode
./sing-box-mock-api --static --fast-tests --seed 42

# Run test suite
go test -race -count=1 ./...
```
