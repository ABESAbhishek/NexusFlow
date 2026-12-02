import { Router } from "express";
import { z } from "zod";
import {
  GraphCompilationError,
  compileVisualPipelineGraph,
  visualEdgeSchema,
  visualNodeSchema
} from "../streams/graphCompiler.js";
import {
  LiveStreamPipelineCoordinator,
  globalLivePipelineCoordinator
} from "../streams/pipelineCoordinator.js";

const pipelineOptionsSchema = z.object({
  deviceIdFilter: z.string().trim().min(1).max(120).optional(),
  metricFilter: z.string().trim().min(1).max(80).optional(),
  movingAverageWindow: z.number().int().min(1).max(1000).optional(),
  mathTransforms: z
    .array(
      z.object({
        operation: z.enum([
          "scale",
          "offset",
          "clamp",
          "celsius_to_fahrenheit",
          "fahrenheit_to_celsius",
          "bar_to_psi",
          "psi_to_bar",
          "abs",
          "round"
        ]),
        factor: z.number().finite().optional(),
        offset: z.number().finite().optional(),
        min: z.number().finite().optional(),
        max: z.number().finite().optional(),
        decimals: z.number().int().min(0).max(8).optional()
      })
    )
    .optional(),
  thresholdRules: z
    .array(
      z.object({
        ruleId: z.string().trim().min(1).max(120),
        metric: z.string().trim().min(1).max(80).optional(),
        deviceId: z.string().trim().min(1).max(120).optional(),
        comparator: z.enum(["gt", "gte", "lt", "lte", "eq", "between", "outside"]),
        threshold: z.number().finite(),
        upperThreshold: z.number().finite().optional(),
        severity: z.enum(["info", "warning", "critical"]).optional()
      })
    )
    .optional()
});

const registerPipelineSchema = z.object({
  pipelineId: z.string().trim().min(1).max(120),
  name: z.string().trim().min(1).max(120),
  enabled: z.boolean().default(true),
  autoDispatchAlerts: z.boolean().default(true),
  options: pipelineOptionsSchema.default({})
});

const compilePipelineSchema = z.object({
  nodes: z.array(visualNodeSchema).min(1).max(100),
  edges: z.array(visualEdgeSchema).max(200).default([]),
  deploy: z.boolean().default(false),
  pipelineId: z.string().trim().min(1).max(120).optional(),
  name: z.string().trim().min(1).max(120).optional(),
  enabled: z.boolean().default(true),
  autoDispatchAlerts: z.boolean().default(true)
});

const updatePipelineStateSchema = z.object({
  state: z.enum(["idle", "running", "paused", "error"])
});

export interface PipelinesRouterDependencies {
  coordinator?: LiveStreamPipelineCoordinator;
}

/**
 * Creates the Express router for compiling visual React Flow graphs and managing
 * live continuous stream pipelines and execution metrics.
 */
export function createPipelinesRouter(deps: PipelinesRouterDependencies = {}): Router {
  const coordinator = deps.coordinator ?? globalLivePipelineCoordinator;
  const router = Router();

  router.get("/", (_req, res) => {
    res.json({
      pipelines: coordinator.getPipelines(),
      metrics: coordinator.getAllMetrics()
    });
  });

  router.post("/", (req, res) => {
    const parsed = registerPipelineSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid pipeline configuration",
        details: parsed.error.flatten()
      });
      return;
    }

    const metrics = coordinator.registerPipeline(parsed.data);
    const saved = coordinator.getPipelines().find((p) => p.pipelineId === parsed.data.pipelineId);
    res.status(201).json({
      pipeline: saved,
      metrics
    });
  });

  router.post("/compile", (req, res) => {
    const parsed = compilePipelineSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid visual graph compile request",
        details: parsed.error.flatten()
      });
      return;
    }

    try {
      const compiled = compileVisualPipelineGraph({
        nodes: parsed.data.nodes,
        edges: parsed.data.edges
      });

      if (!parsed.data.deploy) {
        res.json({
          compiled,
          deployed: false
        });
        return;
      }

      const pipelineId = parsed.data.pipelineId ?? `visual-pipeline-${Date.now()}`;
      const name = parsed.data.name ?? "Compiled Visual Pipeline";
      const metrics = coordinator.registerPipeline({
        pipelineId,
        name,
        enabled: parsed.data.enabled,
        autoDispatchAlerts: parsed.data.autoDispatchAlerts,
        options: compiled.options
      });
      const pipeline = coordinator.getPipelines().find((p) => p.pipelineId === pipelineId);

      res.status(201).json({
        compiled,
        deployed: true,
        pipeline,
        metrics
      });
    } catch (error) {
      if (error instanceof GraphCompilationError) {
        res.status(400).json({
          error: error.message,
          ...(error.details ? { details: error.details } : {})
        });
        return;
      }
      throw error;
    }
  });

  router.get("/:id/metrics", (req, res) => {
    const pipeline = coordinator.getPipelines().find((p) => p.pipelineId === req.params.id);
    const metrics = coordinator.getPipelineMetrics(req.params.id);
    if (!pipeline || !metrics) {
      res.status(404).json({ error: "Pipeline not found" });
      return;
    }

    res.json({
      pipeline,
      metrics
    });
  });

  router.patch("/:id/state", (req, res) => {
    const parsed = updatePipelineStateSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid pipeline state payload",
        details: parsed.error.flatten()
      });
      return;
    }

    const updated = coordinator.setPipelineState(req.params.id, parsed.data.state);
    if (!updated) {
      res.status(404).json({ error: "Pipeline not found" });
      return;
    }

    res.json({
      pipelineId: req.params.id,
      state: parsed.data.state,
      metrics: coordinator.getPipelineMetrics(req.params.id)
    });
  });

  router.delete("/:id", (req, res) => {
    const removed = coordinator.unregisterPipeline(req.params.id);
    if (!removed) {
      res.status(404).json({ error: "Pipeline not found" });
      return;
    }
    res.json({ deleted: true, id: req.params.id });
  });

  return router;
}

export const pipelinesRouter = createPipelinesRouter();
