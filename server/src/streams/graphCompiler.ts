import { z } from "zod";
import type {
  MathOperationType,
  MathTransformConfig,
  StreamPipelineOptions,
  ThresholdComparator,
  ThresholdRuleConfig
} from "./operators.js";

const mathOperationEnum = z.enum([
  "scale",
  "offset",
  "clamp",
  "celsius_to_fahrenheit",
  "fahrenheit_to_celsius",
  "bar_to_psi",
  "psi_to_bar",
  "abs",
  "round"
]);

const comparatorEnum = z.enum(["gt", "gte", "lt", "lte", "eq", "between", "outside"]);
const severityEnum = z.enum(["info", "warning", "critical"]);

export const visualNodeSchema = z.object({
  id: z.string().trim().min(1).max(120),
  type: z.enum(["sensor", "filter", "alert"]),
  data: z
    .object({
      title: z.string().trim().max(120).optional(),
      subtitle: z.string().trim().max(200).optional(),
      deviceId: z.string().trim().min(1).max(120).optional(),
      metric: z.string().trim().min(1).max(80).optional(),
      kind: z.enum(["moving_average", "math"]).optional(),
      windowSize: z.number().int().min(1).max(1000).optional(),
      movingAverageWindow: z.number().int().min(1).max(1000).optional(),
      operation: mathOperationEnum.optional(),
      factor: z.number().finite().optional(),
      offset: z.number().finite().optional(),
      min: z.number().finite().optional(),
      max: z.number().finite().optional(),
      decimals: z.number().int().min(0).max(8).optional(),
      ruleId: z.string().trim().min(1).max(120).optional(),
      comparator: comparatorEnum.optional(),
      threshold: z.number().finite().optional(),
      upperThreshold: z.number().finite().optional(),
      severity: severityEnum.optional()
    })
    .default({})
});

export const visualEdgeSchema = z.object({
  id: z.string().trim().min(1).max(120).optional(),
  source: z.string().trim().min(1).max(120),
  target: z.string().trim().min(1).max(120)
});

export const visualGraphSchema = z.object({
  nodes: z.array(visualNodeSchema).min(1).max(100),
  edges: z.array(visualEdgeSchema).max(200).default([])
});

export type VisualPipelineNode = z.infer<typeof visualNodeSchema>;
export type VisualPipelineEdge = z.infer<typeof visualEdgeSchema>;
export type VisualPipelineGraph = z.infer<typeof visualGraphSchema>;

export interface CompiledVisualPipeline {
  options: StreamPipelineOptions;
  summary: {
    nodeCount: number;
    edgeCount: number;
    executionOrder: string[];
    hasMovingAverage: boolean;
    mathTransformCount: number;
    thresholdRuleCount: number;
  };
}

export class GraphCompilationError extends Error {
  public readonly details?: unknown;

  constructor(message: string, details?: unknown) {
    super(message);
    this.name = "GraphCompilationError";
    this.details = details;
  }
}

function parseWindowFromSubtitle(subtitle?: string): number | undefined {
  if (!subtitle) return undefined;
  const match = subtitle.match(/window[^\d]*(\d+)/i);
  if (!match?.[1]) return undefined;
  const parsed = Number.parseInt(match[1], 10);
  return Number.isInteger(parsed) && parsed >= 1 && parsed <= 1000 ? parsed : undefined;
}

function parseThresholdFromSubtitle(subtitle?: string): number | undefined {
  if (!subtitle) return undefined;
  const match = subtitle.match(/(-?\d+(?:\.\d+)?)/);
  if (!match?.[1]) return undefined;
  const parsed = Number.parseFloat(match[1]);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function parseMetricFromSubtitle(subtitle?: string): string | undefined {
  if (!subtitle) return undefined;
  const token = subtitle.split(/[·|,]/)[0]?.trim().toLowerCase();
  if (!token || token === "telemetry source") return undefined;
  return token.replace(/\s+/g, "_");
}

function inferMathOperationFromNode(node: VisualPipelineNode): MathOperationType | undefined {
  if (node.data.operation) return node.data.operation;
  const combined = `${node.data.title ?? ""} ${node.data.subtitle ?? ""}`.toLowerCase();
  if (combined.includes("fahrenheit")) return "celsius_to_fahrenheit";
  if (combined.includes("psi")) return "bar_to_psi";
  if (combined.includes("clamp")) return "clamp";
  if (combined.includes("scale")) return "scale";
  if (combined.includes("offset")) return "offset";
  if (combined.includes("round")) return "round";
  if (combined.includes("abs")) return "abs";
  return undefined;
}

/**
 * Validates and compiles a React Flow visual pipeline graph (nodes + edges)
 * into executable StreamPipelineOptions for LiveStreamPipelineCoordinator.
 */
export function compileVisualPipelineGraph(input: unknown): CompiledVisualPipeline {
  const parsed = visualGraphSchema.safeParse(input);
  if (!parsed.success) {
    throw new GraphCompilationError("Invalid visual pipeline graph structure", parsed.error.flatten());
  }

  const { nodes, edges } = parsed.data;
  const nodeMap = new Map<string, VisualPipelineNode>();
  for (const node of nodes) {
    if (nodeMap.has(node.id)) {
      throw new GraphCompilationError(`Duplicate node id "${node.id}" in visual graph`);
    }
    nodeMap.set(node.id, node);
  }

  const adjacency = new Map<string, string[]>();
  const inDegree = new Map<string, number>();
  for (const node of nodes) {
    adjacency.set(node.id, []);
    inDegree.set(node.id, 0);
  }

  for (const edge of edges) {
    const sourceNode = nodeMap.get(edge.source);
    const targetNode = nodeMap.get(edge.target);
    if (!sourceNode || !targetNode) {
      throw new GraphCompilationError(
        `Edge references unknown node (${edge.source} -> ${edge.target})`
      );
    }
    if (edge.source === edge.target) {
      throw new GraphCompilationError(`Self-loop detected on node "${edge.source}"`);
    }
    adjacency.get(edge.source)?.push(edge.target);
    inDegree.set(edge.target, (inDegree.get(edge.target) ?? 0) + 1);
  }

  // Kahn's topological sort to verify DAG acyclicity and preserve transform order
  const queue: string[] = [];
  for (const [id, deg] of inDegree.entries()) {
    if (deg === 0) queue.push(id);
  }

  const executionOrder: string[] = [];
  while (queue.length > 0) {
    const current = queue.shift()!;
    executionOrder.push(current);
    for (const neighbor of adjacency.get(current) ?? []) {
      const nextDeg = (inDegree.get(neighbor) ?? 0) - 1;
      inDegree.set(neighbor, nextDeg);
      if (nextDeg === 0) queue.push(neighbor);
    }
  }

  if (executionOrder.length !== nodes.length) {
    throw new GraphCompilationError("Visual pipeline graph contains a cycle and cannot be compiled");
  }

  const sensorNodes = nodes.filter((node) => node.type === "sensor");
  if (sensorNodes.length === 0) {
    throw new GraphCompilationError("Visual pipeline graph must include at least one sensor node");
  }

  // Determine nodes reachable from sensor sources
  const reachable = new Set<string>();
  const bfsQueue = sensorNodes.map((s) => s.id);
  for (const id of bfsQueue) reachable.add(id);

  while (bfsQueue.length > 0) {
    const curr = bfsQueue.shift()!;
    for (const next of adjacency.get(curr) ?? []) {
      if (!reachable.has(next)) {
        reachable.add(next);
        bfsQueue.push(next);
      }
    }
  }

  const orderedReachable = executionOrder
    .filter((id) => reachable.has(id))
    .map((id) => nodeMap.get(id)!);

  const primarySensor = sensorNodes[0]!;
  const deviceIdFilter = primarySensor.data.deviceId;
  const metricFilter =
    primarySensor.data.metric ?? parseMetricFromSubtitle(primarySensor.data.subtitle);

  const mathTransforms: MathTransformConfig[] = [];
  let movingAverageWindow: number | undefined;
  const thresholdRules: ThresholdRuleConfig[] = [];

  for (const node of orderedReachable) {
    if (node.type === "filter") {
      const windowFromNode =
        node.data.movingAverageWindow ??
        node.data.windowSize ??
        parseWindowFromSubtitle(node.data.subtitle);
      const isMovingAverage =
        node.data.kind === "moving_average" ||
        (node.data.kind !== "math" &&
          (windowFromNode !== undefined ||
            (node.data.title ?? "").toLowerCase().includes("moving average")));

      if (isMovingAverage) {
        movingAverageWindow = windowFromNode ?? 5;
      }

      const operation = inferMathOperationFromNode(node);
      if (operation) {
        mathTransforms.push({
          operation,
          ...(node.data.factor !== undefined ? { factor: node.data.factor } : {}),
          ...(node.data.offset !== undefined ? { offset: node.data.offset } : {}),
          ...(node.data.min !== undefined ? { min: node.data.min } : {}),
          ...(node.data.max !== undefined ? { max: node.data.max } : {}),
          ...(node.data.decimals !== undefined ? { decimals: node.data.decimals } : {})
        });
      }
    } else if (node.type === "alert") {
      const threshold =
        node.data.threshold ?? parseThresholdFromSubtitle(node.data.subtitle);
      if (threshold === undefined) {
        throw new GraphCompilationError(
          `Alert node "${node.id}" is missing a numeric threshold`
        );
      }

      const comparator: ThresholdComparator = node.data.comparator ?? "gt";
      thresholdRules.push({
        ruleId: node.data.ruleId ?? `${node.id}-rule`,
        ...(node.data.deviceId ?? deviceIdFilter
          ? { deviceId: node.data.deviceId ?? deviceIdFilter }
          : {}),
        ...(node.data.metric ?? metricFilter
          ? { metric: node.data.metric ?? metricFilter }
          : {}),
        comparator,
        threshold,
        ...(node.data.upperThreshold !== undefined
          ? { upperThreshold: node.data.upperThreshold }
          : {}),
        severity: node.data.severity ?? "warning"
      });
    }
  }

  const options: StreamPipelineOptions = {
    ...(deviceIdFilter ? { deviceIdFilter } : {}),
    ...(metricFilter ? { metricFilter } : {}),
    ...(mathTransforms.length > 0 ? { mathTransforms } : {}),
    ...(movingAverageWindow !== undefined ? { movingAverageWindow } : {}),
    ...(thresholdRules.length > 0 ? { thresholdRules } : {})
  };

  return {
    options,
    summary: {
      nodeCount: nodes.length,
      edgeCount: edges.length,
      executionOrder: orderedReachable.map((n) => n.id),
      hasMovingAverage: movingAverageWindow !== undefined,
      mathTransformCount: mathTransforms.length,
      thresholdRuleCount: thresholdRules.length
    }
  };
}
