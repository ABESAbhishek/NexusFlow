# NexusFlow — Submission and Demonstration Guide

## Project objective

NexusFlow provides a visual way to define industrial telemetry processing pipelines. Instead of hard-coding each device rule, an operator connects source, processing, and alert nodes on a canvas. The backend validates the graph and executes its compiled rules against incoming sensor readings.

## Main modules

1. **Workflow Studio (React + React Flow):** node palette, canvas editing, edge connections, node configuration, local draft persistence.
2. **Graph compiler:** Zod validation, duplicate/reference checks, cycle detection, topological execution order, sensor filters, moving-average and math transform compilation, threshold rule generation.
3. **Telemetry API:** single/batch schema validation, ingestion, recent-reading queries and stream evaluation.
4. **Persistence:** MongoDB time-series collection keyed by timestamp and device/metric metadata.
5. **Live stream layer:** broadcaster, Server-Sent Events, WebSocket transport, subscription filters, sequence buffering and reconnect recovery.
6. **Pipeline coordinator:** continuous reading processing, moving-average state per pipeline, math transforms, threshold evaluation, execution metrics.
7. **Alert services:** alert broadcast, webhook dispatcher and mock SMS provider with recipient filtering, cooldowns and delivery audit history.
8. **Simulator and CI:** synthetic sensor feed CLI, backend unit/integration tests, TypeScript checks and production builds.

## Local setup

Prerequisites: Node.js 20+, npm 10+, and MongoDB 5.0+ if persistent storage is required.

```bash
npm install
cp server/.env.example server/.env
cp client/.env.example client/.env
npm run dev
```

Set `MONGODB_URI` in `server/.env`. Set `VITE_API_URL` in `client/.env` only when the API is not at `http://localhost:3001`.

## Five-minute demonstration

1. Start the application and open http://localhost:5173.
2. Confirm the backend status indicator. With MongoDB connected it should report online; without MongoDB the API can still demonstrate ephemeral streaming and will report degraded.
3. Show the three-node example graph: sensor → moving average → alert.
4. Select the sensor node and explain device ID and metric matching.
5. Select the processing node and explain the moving-average window. The compiler also supports scale, offset, clamp, round, absolute value and Celsius/Fahrenheit conversion.
6. Select the alert node and explain the threshold rule.
7. Deploy the graph. Explain that the browser sends the graph to the backend compiler, which validates and registers a running pipeline.
8. Send test telemetry. Explain that the batch ingestion endpoint broadcasts readings; the coordinator processes them and evaluates the threshold.
9. Point out the live chart and backend-generated alert status. This demonstrates the source → transform → action flow.
10. Briefly show the API health, pipeline metrics, and test suite.

## Verification commands

```bash
npm run typecheck
npm test
npm run build
npm run simulate -- --count 50 --batch
```

The simulator posts generated readings to the local API. For a non-networking preview, use `npm run simulate -- --count 10 --dry-run`.

## Submission checklist

- [ ] Node.js 20+ and npm installed.
- [ ] Dependencies installed from repository root.
- [ ] Backend environment file configured.
- [ ] MongoDB connection verified if persistence is part of the demonstration.
- [ ] API health endpoint checked.
- [ ] Visual graph deployed successfully.
- [ ] Test telemetry accepted and visible on the live chart.
- [ ] Threshold alert received from the backend.
- [ ] `npm run typecheck`, `npm test`, and `npm run build` pass.

## Known limitations to disclose

- The SMS provider is a mock implementation. It records simulated delivery receipts and does not contact a carrier.
- Pipeline definitions and execution metrics are in-memory; restarting the backend clears registered pipelines.
- Stream-only mode does not persist telemetry.
- Authentication, authorization and multi-tenant isolation are not implemented. Do not expose the demo API publicly without adding these controls.
- The browser's Save graph feature stores a local draft in that browser; backend pipeline deployment is a separate action.
