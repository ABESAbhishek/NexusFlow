import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { compileVisualPipelineGraph } from "../streams/graphCompiler.js";

describe("visual graph compiler", () => {
  it("compiles a sensor → moving average → threshold alert workflow", () => {
    const compiled = compileVisualPipelineGraph({
      nodes: [
        { id: "sensor-1", type: "sensor", data: { deviceId: "turbine-01", metric: "temperature" } },
        { id: "filter-1", type: "filter", data: { kind: "moving_average", movingAverageWindow: 5 } },
        { id: "alert-1", type: "alert", data: { threshold: 80, comparator: "gt", severity: "warning" } }
      ],
      edges: [
        { source: "sensor-1", target: "filter-1" },
        { source: "filter-1", target: "alert-1" }
      ]
    });

    assert.equal(compiled.options.deviceIdFilter, "turbine-01");
    assert.equal(compiled.options.metricFilter, "temperature");
    assert.equal(compiled.options.movingAverageWindow, 5);
    assert.equal(compiled.options.thresholdRules?.[0]?.threshold, 80);
    assert.deepEqual(compiled.summary.executionOrder, ["sensor-1", "filter-1", "alert-1"]);
  });

  it("does not interpret a math transform as a moving average because of a stale node title", () => {
    const compiled = compileVisualPipelineGraph({
      nodes: [
        { id: "sensor-1", type: "sensor", data: { deviceId: "turbine-01", metric: "temperature" } },
        { id: "filter-1", type: "filter", data: { title: "Moving Average", kind: "math", operation: "scale", factor: 2 } },
        { id: "alert-1", type: "alert", data: { threshold: 80 } }
      ],
      edges: [
        { source: "sensor-1", target: "filter-1" },
        { source: "filter-1", target: "alert-1" }
      ]
    });

    assert.equal(compiled.options.movingAverageWindow, undefined);
    assert.equal(compiled.options.mathTransforms?.[0]?.operation, "scale");
  });

  it("rejects cyclic workflow graphs", () => {
    assert.throws(() => compileVisualPipelineGraph({
      nodes: [
        { id: "sensor-1", type: "sensor", data: { metric: "temperature" } },
        { id: "filter-1", type: "filter", data: { kind: "moving_average", windowSize: 3 } }
      ],
      edges: [
        { source: "sensor-1", target: "filter-1" },
        { source: "filter-1", target: "sensor-1" }
      ]
    }), /cycle/i);
  });
});
