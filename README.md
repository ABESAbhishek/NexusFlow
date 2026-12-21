# NexusFlow — Visual IoT Telemetry & Rule Engine

NexusFlow is a full-stack visual workflow studio for ingesting industrial sensor telemetry, compiling React Flow graphs into executable rules, processing live readings, and distributing threshold alerts.

## Features

- **Visual pipeline editor:** drag-and-drop sensor, processing, and alert nodes; connect ports; configure nodes; save and restore the graph in browser storage.
- **Graph compiler:** validates node and edge schemas, checks references and cycles, determines execution order, and compiles visual nodes into backend processing options.
- **Telemetry ingestion:** single and batch ingestion with schema validation and bounded batches.
- **Time-series persistence:** MongoDB time-series collection with device and metric metadata.
- **Live updates:** Server-Sent Events (SSE) dashboard stream and a native WebSocket telemetry endpoint with subscription/recovery support.
- **Stream processing:** moving averages, mathematical transforms, device/metric filters, and threshold comparators.
- **Alerting:** alert broadcasts, configurable webhook endpoints, and an auditable mock SMS provider with cooldown handling.
- **Operations:** health endpoint, pipeline metrics/state controls, simulator CLI, automated backend tests, TypeScript checks, and production builds.

## Architecture

```text
React Flow Studio
      |
      | POST /api/pipelines/compile
      v
Graph Compiler ---> Live Pipeline Coordinator
                           ^
                           |
Sensor / Simulator --> Telemetry API --> Broadcaster --> SSE / WebSocket
                           |                   |
                           v                   v
                      MongoDB TS          Dashboard
                           |
                           v
                 Math + Moving Average
                           |
                     Threshold Rules
                           |
              Alert Broadcaster / Webhooks / Mock SMS
```

## Requirements

- Node.js 20 or newer
- npm 10 or newer
- MongoDB 5.0+ for persistent time-series storage (optional for ephemeral stream-only demonstrations)

## Quick start

1. Install dependencies from the repository root:

   ```bash
   npm install
   ```

2. Configure the backend:

   ```bash
   cp server/.env.example server/.env
   ```

   Set `MONGODB_URI` to your local MongoDB or Atlas connection string. If MongoDB is unavailable, the API still starts in ephemeral stream-only mode; telemetry is not persisted in that mode.

3. Configure the frontend (optional; defaults to localhost:3001):

   ```bash
   cp client/.env.example client/.env
   ```

4. Start API and frontend:

   ```bash
   npm run dev
   ```

   - Frontend: http://localhost:5173
   - API: http://localhost:3001
   - Health: http://localhost:3001/api/health

## Demonstrate the complete workflow

1. Open the frontend and confirm the API status in the workspace panel.
2. Keep the starter graph connected: **Turbine Sensor → Moving Average → SMS Alert**.
3. Select each node to review its configuration. The default sensor identity is `turbine-01`, metric `temperature`, moving-average window `5`, and alert threshold `80`.
4. Click **Deploy workflow**. The frontend posts the React Flow graph to `POST /api/pipelines/compile`; the backend validates, compiles, and registers a running pipeline.
5. Click **Send test telemetry**. The frontend sends a batch of readings to `POST /api/telemetry/batch`.
6. Watch the live telemetry chart update over SSE and the execution panel receive the threshold alert from the backend.
7. Use **Save graph** to persist the canvas draft locally, or **Reset starter** to restore the example graph.

The test telemetry button deliberately sends readings above the configured threshold so the alert path can be demonstrated. It is a demo action, not a real sensor feed.

## API reference

Base URL: `http://localhost:3001`

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/health` | API and MongoDB health |
| POST | `/api/telemetry/validate` | Validate one reading or a batch |
| POST | `/api/telemetry` | Ingest one reading |
| POST | `/api/telemetry/batch` | Ingest 1–1000 readings |
| GET | `/api/telemetry/recent` | Query recent telemetry |
| GET | `/api/telemetry/stream` | Subscribe to live events using SSE |
| POST | `/api/telemetry/evaluate` | Evaluate a finite set of readings |
| POST | `/api/pipelines/compile` | Compile and optionally deploy a visual graph |
| GET | `/api/pipelines` | List registered pipelines and metrics |
| GET | `/api/pipelines/:id/metrics` | Read one pipeline's metrics |
| PATCH | `/api/pipelines/:id/state` | Set pipeline state |
| DELETE | `/api/pipelines/:id` | Remove a pipeline |
| GET | `/api/alerts/recipients` | List mock SMS recipients |
| POST | `/api/alerts/recipients` | Register a mock SMS recipient |
| GET | `/api/alerts/webhooks` | List webhook endpoints and recent deliveries |
| POST | `/api/alerts/webhooks` | Register a webhook endpoint |
| GET | `/api/alerts/history` | Read alert delivery history |
| GET | `/ws/telemetry` | Native WebSocket stream (upgrade path) |

Example telemetry payload:

```json
{
  "deviceId": "turbine-01",
  "metric": "temperature",
  "value": 74.2,
  "unit": "celsius",
  "timestamp": "2026-12-21T08:00:00.000Z",
  "location": "factory-floor-a"
}
```

## Development and verification

Run these from the repository root:

```bash
npm run typecheck
npm test
npm run build
npm run simulate -- --count 50 --batch
```

The CI workflow runs typechecking, the backend test suite, and production builds on pushes to `main` and feature branches and on pull requests targeting `main`.

## Important implementation notes

- The SMS provider included in this project is intentionally a **mock transport**. It validates recipients, applies severity/device/location filters and cooldowns, and records delivery receipts; it does not send real SMS messages.
- Webhook dispatch is real HTTP delivery to endpoints explicitly configured through the alerts API. Only register endpoints you control.
- Pipeline registrations and metrics are held in process memory. They are not a durable pipeline-definition store and are cleared when the API process restarts.
- Without MongoDB, telemetry is streamed through the in-memory broadcaster and is not durable.
- The application is a submission/demo prototype. It does not include user authentication, role-based access control, or production secrets management.

## Project layout

- `client/` — React, TypeScript, Vite, React Flow, Recharts dashboard.
- `server/` — Express API, MongoDB persistence, graph compiler, stream coordinator, SSE/WebSocket services, alerting and simulator.
- `docs/SUBMISSION_GUIDE.md` — setup, demonstration checklist, architecture and known limitations.
