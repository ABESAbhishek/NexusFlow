import { app } from "./app.js";
import { env } from "./config/env.js";
import { closeDatabase, connectDatabase } from "./db/mongo.js";
import { globalWebSocketServer } from "./streams/wsServer.js";

async function start() {
  try {
    await connectDatabase();
  } catch (error) {
    console.warn(
      "MongoDB is unavailable; starting NexusFlow in ephemeral stream-only mode.",
      error instanceof Error ? error.message : error
    );
  }
  const server = app.listen(env.PORT, () => {
    console.info(`NexusFlow API listening on http://localhost:${env.PORT}`);
    console.info(`NexusFlow WebSocket stream listening on ws://localhost:${env.PORT}/ws/telemetry`);
  });

  globalWebSocketServer.attach(server, "/ws/telemetry");

  const shutdown = (signal: string) => {
    console.info(`${signal} received; shutting down gracefully`);
    globalWebSocketServer.close();
    server.close(() => {
      void closeDatabase().finally(() => process.exit(0));
    });
  };

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

start().catch((error) => {
  console.error("Unable to start NexusFlow API:", error);
  process.exit(1);
});
