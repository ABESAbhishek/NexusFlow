import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Background, Controls, MiniMap, ReactFlow, ReactFlowProvider, useReactFlow,
  addEdge, useEdgesState, useNodesState, type Connection, type Node,
  type NodeTypes, Handle, Position
} from "@xyflow/react";
import { Activity, AlertTriangle, Cpu, Database, Gauge, Plus, Radio, Save, Workflow } from "lucide-react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis
} from "recharts";

type PipelineNodeData = {
  title: string;
  subtitle: string;
  accent: string;
  sensorType?: string;
  unit?: string;
  operation?: string;
  windowSize?: number;
  alertType?: string;
  threshold?: number;
  message?: string;
  deviceId?: string;
  factor?: number;
  offset?: number;
  min?: number;
  max?: number;
  decimals?: number;
};

function SensorNode({ data }: { data: PipelineNodeData }) {
  return <div className="pipeline-node sensor-node">
    <Handle type="source" position={Position.Right} />
    <div className="node-icon"><Radio size={16} /></div>
    <div><strong>{data.title}</strong><span>{data.subtitle}</span></div>
    <i className="status-dot" />
  </div>;
}

function FilterNode({ data }: { data: PipelineNodeData }) {
  return <div className="pipeline-node filter-node">
    <Handle type="target" position={Position.Left} />
    <Handle type="source" position={Position.Right} />
    <div className="node-icon"><Gauge size={16} /></div>
    <div><strong>{data.title}</strong><span>{data.subtitle}</span></div>
  </div>;
}

function AlertNode({ data }: { data: PipelineNodeData }) {
  return <div className="pipeline-node alert-node">
    <Handle type="target" position={Position.Left} />
    <div className="node-icon"><AlertTriangle size={16} /></div>
    <div><strong>{data.title}</strong><span>{data.subtitle}</span></div>
  </div>;
}

const nodeTypes: NodeTypes = { sensor: SensorNode, filter: FilterNode, alert: AlertNode };
type TelemetryPoint = { time: string; temperature: number };

const API_BASE = (
  import.meta as ImportMeta & { env: { VITE_API_URL?: string } }
).env.VITE_API_URL ?? "http://localhost:3001";

function calculateMathResult(
  readings: TelemetryPoint[],
  windowSize: number | undefined
): number {
  if (readings.length === 0) return 0;
  const size = Math.min(Math.max(Math.floor(windowSize ?? 5), 1), readings.length);
  const values = readings.slice(-size).map((item) => item.temperature);
  return values.reduce((total, value) => total + value, 0) / values.length;
}

type ConnectedWorkflow = {
  sensorNode: Node;
  mathNode: Node;
  alertNode: Node;
};


type WorkflowValidation = {
  workflow: ConnectedWorkflow | null;
  message: string;
};

function findConnectedWorkflow(
  nodes: Node[],
  edges: { source: string; target: string }[]
): WorkflowValidation {
  const sensorNodes = nodes.filter((node) => node.type === "sensor");
  const mathNodes = nodes.filter((node) => node.type === "filter");
  const alertNodes = nodes.filter((node) => node.type === "alert");

  if (sensorNodes.length === 0) {
    return {
      workflow: null,
      message: "Add a Data Source node to begin."
    };
  }

  if (mathNodes.length === 0) {
    return {
      workflow: null,
      message: "Add a Math Operation node to process telemetry."
    };
  }

  if (alertNodes.length === 0) {
    return {
      workflow: null,
      message: "Add an Action Trigger node to complete the workflow."
    };
  }

  for (const sensorNode of sensorNodes) {
    const sensorToMath = edges.find(
      (edge) =>
        edge.source === sensorNode.id &&
        mathNodes.some((node) => node.id === edge.target)
    );

    if (!sensorToMath) continue;

    const mathNode = mathNodes.find(
      (node) => node.id === sensorToMath.target
    );

    if (!mathNode) continue;

    const mathToAlert = edges.find(
      (edge) =>
        edge.source === mathNode.id &&
        alertNodes.some((node) => node.id === edge.target)
    );

    if (!mathToAlert) continue;

    const alertNode = alertNodes.find(
      (node) => node.id === mathToAlert.target
    );

    if (!alertNode) continue;

    return {
      workflow: { sensorNode, mathNode, alertNode },
      message: "Workflow is connected and ready for evaluation."
    };
  }

  const hasSensorToMathConnection = edges.some(
    (edge) =>
      sensorNodes.some((node) => node.id === edge.source) &&
      mathNodes.some((node) => node.id === edge.target)
  );

  if (!hasSensorToMathConnection) {
    return {
      workflow: null,
      message: "Connect the Data Source node to the Math Operation node."
    };
  }

  return {
    workflow: null,
    message: "Connect the Math Operation node to the Action Trigger node."
  };
}


function TelemetryChart({
  readings,
  operation,
  windowSize
}: {
  readings: TelemetryPoint[];
  operation?: string;
  windowSize?: number;
}) {
  const mathResult = calculateMathResult(readings, windowSize);
  const values = readings.map((item) => item.temperature);
  const current = values.length ? values[values.length - 1] : null;
  const maximum = values.length ? Math.max(...values) : null;
  const minimum = values.length ? Math.min(...values) : null;

  return (
    <div className="telemetry-panel">
      <div className="telemetry-heading">
        <div>
          <span className="eyebrow">SENSOR ANALYTICS</span>
          <h2>Temperature telemetry</h2>
        </div>
        <span className="telemetry-unit">°C · LIVE API STREAM</span>
      </div>

      <div className="telemetry-stats">
        <div className="telemetry-stat">
          <span>Current</span>
          <strong>{current === null ? "—" : `${current}°C`}</strong>
        </div>

        <div className="telemetry-stat">
          <span>{operation ?? "Moving Average"}</span>
          <strong>{readings.length ? `${mathResult.toFixed(2)}°C` : "—"}</strong>
        </div>

        <div className="telemetry-stat">
          <span>Maximum</span>
          <strong>{maximum === null ? "—" : `${maximum}°C`}</strong>
        </div>

        <div className="telemetry-stat">
          <span>Minimum</span>
          <strong>{minimum === null ? "—" : `${minimum}°C`}</strong>
        </div>
      </div>

      <div className="telemetry-chart">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={readings}>
            <CartesianGrid stroke="#253244" strokeDasharray="3 3" />
            <XAxis dataKey="time" stroke="#8293a7" />
            <YAxis stroke="#8293a7" />
            <Tooltip
              contentStyle={{
                background: "#101b29",
                border: "1px solid #34465c",
                borderRadius: "8px",
                color: "#e8eef7"
              }}
            />
            <Line
              type="monotone"
              dataKey="temperature"
              stroke="#42c9e3"
              strokeWidth={2}
              dot={{ r: 3, fill: "#42c9e3" }}
              activeDot={{ r: 6 }}
            />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}
const initialNodes: Node[] = [
  {
    id: "sensor-1",
    type: "sensor",
    position: { x: 90, y: 150 },
    data: {
      title: "Turbine Sensor",
      subtitle: "temperature · °C",
      accent: "cyan",
      sensorType: "Temperature",
      unit: "°C"
    }
  },
  {
    id: "filter-1",
    type: "filter",
    position: { x: 390, y: 150 },
    data: {
      title: "Moving Average",
      subtitle: "window · 5 samples",
      accent: "violet",
      operation: "Moving Average",
      windowSize: 5
    }
  },
  {
    id: "alert-1",
    type: "alert",
    position: { x: 700, y: 150 },
    data: {
      title: "SMS Alert",
      subtitle: "threshold · 80 °C",
      accent: "orange",
      alertType: "SMS",
      threshold: 80,
      message: "Temperature threshold exceeded!"
    }
  }
];
const initialEdges = [
  { id: "e-sensor-filter", source: "sensor-1", target: "filter-1", animated: true },
  { id: "e-filter-alert", source: "filter-1", target: "alert-1", animated: true }
];

const GRAPH_STORAGE_KEY = "nexusflow-week1-graph";
type SavedGraph = { nodes: Node[]; edges: typeof initialEdges; savedAt?: string };


function readSavedGraph(): SavedGraph | null {
  try {
    const raw = localStorage.getItem(GRAPH_STORAGE_KEY);

    if (!raw) return null;

    const parsed: unknown = JSON.parse(raw);

    if (
      typeof parsed !== "object" ||
      parsed === null ||
      !("nodes" in parsed) ||
      !("edges" in parsed) ||
      !Array.isArray(parsed.nodes) ||
      !Array.isArray(parsed.edges)
    ) {
      return null;
    }

    const nodeIds = new Set<string>();

    const validNodes = parsed.nodes.every((node) => {
      if (
        typeof node !== "object" ||
        node === null ||
        !("id" in node) ||
        typeof node.id !== "string" ||
        !node.id.trim() ||
        nodeIds.has(node.id) ||
        !("position" in node) ||
        typeof node.position !== "object" ||
        node.position === null ||
        !("x" in node.position) ||
        typeof node.position.x !== "number" ||
        !Number.isFinite(node.position.x) ||
        !("y" in node.position) ||
        typeof node.position.y !== "number" ||
        !Number.isFinite(node.position.y) ||
        !("data" in node) ||
        typeof node.data !== "object" ||
        node.data === null
      ) {
        return false;
      }

      nodeIds.add(node.id);
      return true;
    });

    const validEdges = parsed.edges.every(
      (edge) =>
        typeof edge === "object" &&
        edge !== null &&
        "id" in edge &&
        typeof edge.id === "string" &&
        "source" in edge &&
        typeof edge.source === "string" &&
        nodeIds.has(edge.source) &&
        "target" in edge &&
        typeof edge.target === "string" &&
        nodeIds.has(edge.target)
    );

    if (!validNodes || !validEdges) return null;

    return parsed as SavedGraph;
  } catch {
    return null;
  }
}


function Studio() {
  const restoredGraph = useMemo(() => readSavedGraph(), []);
  const [nodes, setNodes, onNodesChange] = useNodesState(restoredGraph?.nodes ?? initialNodes);
  const [edges, setEdges, onEdgesChange] = useEdgesState(restoredGraph?.edges ?? initialEdges);
  const [saved, setSaved] = useState(Boolean(restoredGraph));
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [actionResult, setActionResult] = useState<{
    status: "triggered" | "waiting";
    message: string;
    value: number;
    actionType: string;
  } | null>(null);
  const [workflowMessage, setWorkflowMessage] = useState(
    "Connect the starter graph, then deploy it to the live pipeline engine."
  );
  const [telemetryData, setTelemetryData] = useState<TelemetryPoint[]>([]);
  const [apiStatus, setApiStatus] = useState<"checking" | "online" | "degraded" | "offline">("checking");
  const [apiMessage, setApiMessage] = useState("Checking API connection…");
  const [pipelineId, setPipelineId] = useState<string | null>(null);
  const [deploying, setDeploying] = useState(false);
  const [lastEvent, setLastEvent] = useState("Waiting for live telemetry");
  const deployedPipelineRef = useRef<string | null>(null);
  const { screenToFlowPosition } = useReactFlow();

  useEffect(() => {
    let active = true;
    const loadInitialData = async () => {
      try {
        const healthResponse = await fetch(`${API_BASE}/api/health`);
        const health = await healthResponse.json() as { status?: string; database?: string };
        if (!active) return;
        setApiStatus(healthResponse.ok ? "online" : "degraded");
        setApiMessage(health.database === "connected"
          ? "API and MongoDB connected"
          : "API reachable · running in stream-only mode");

        const recentResponse = await fetch(`${API_BASE}/api/telemetry/recent?deviceId=turbine-01&metric=temperature&limit=60`);
        if (recentResponse.ok) {
          const body = await recentResponse.json() as { readings?: Array<Record<string, unknown>> };
          const rows = (body.readings ?? []).map((row) => {
            const timestamp = new Date(String(row.timestamp ?? Date.now()));
            return {
              time: timestamp.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }),
              temperature: Number(row.value)
            };
          }).filter((row) => Number.isFinite(row.temperature));
          if (active && rows.length) setTelemetryData(rows.reverse());
        }
      } catch {
        if (active) {
          setApiStatus("offline");
          setApiMessage("API unavailable · start the backend on port 3001");
        }
      }
    };

    void loadInitialData();
    const stream = new EventSource(`${API_BASE}/api/telemetry/stream`);
    stream.onopen = () => {
      if (active) setLastEvent("Live stream connected");
    };
    stream.onmessage = (event) => {
      try {
        const packet = JSON.parse(event.data) as {
          type?: string;
          payload?: Record<string, unknown>;
        };
        const payload = packet.payload;
        if (!payload) return;
        if (packet.type === "telemetry") {
          const metric = String(payload.metric ?? (payload.metadata as Record<string, unknown> | undefined)?.metric ?? "");
          const value = Number(payload.value);
          if (metric.toLowerCase() === "temperature" && Number.isFinite(value)) {
            const timestamp = new Date(String(payload.timestamp ?? Date.now()));
            setTelemetryData((current) => [...current.slice(-59), {
              time: timestamp.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }),
              temperature: value
            }]);
            setLastEvent("Telemetry received from backend");
          }
        } else if (packet.type === "alert") {
          const value = Number(payload.value);
          setActionResult({
            status: "triggered",
            message: `Backend alert: ${String(payload.deviceId ?? "sensor")} ${String(payload.metric ?? "metric")} crossed its configured threshold.`,
            value: Number.isFinite(value) ? value : 0,
            actionType: String(payload.severity ?? "warning").toUpperCase()
          });
          setLastEvent("Threshold alert received");
        }
      } catch {
        setLastEvent("Received an unreadable stream event");
      }
    };
    stream.onerror = () => {
      if (active) setLastEvent("Reconnecting to live stream…");
    };

    return () => {
      active = false;
      stream.close();
    };
  }, []);

  const onDragStart = (
    event: React.DragEvent<HTMLButtonElement>,
    nodeType: "sensor" | "filter" | "alert"
  ) => {
    event.dataTransfer.setData("application/reactflow", nodeType);
    event.dataTransfer.effectAllowed = "move";
  };

  const onDragOver = (event: React.DragEvent<HTMLDivElement>) => {
    event.preventDefault();
    event.dataTransfer.dropEffect = "move";
  };

  const onDrop = (event: React.DragEvent<HTMLDivElement>) => {
    event.preventDefault();

    const type = event.dataTransfer.getData("application/reactflow") as
      | "sensor"
      | "filter"
      | "alert";

    if (!["sensor", "filter", "alert"].includes(type)) return;

    const config: Record<string, PipelineNodeData> = {
      sensor: {
        title: "New Sensor",
        subtitle: "temperature · °C",
        accent: "cyan",
        sensorType: "Temperature",
        unit: "°C"
      },
      filter: {
        title: "Math Operation",
        subtitle: "window · 5 samples",
        accent: "violet",
        operation: "Moving Average",
        windowSize: 5
      },
      alert: {
        title: "Action Trigger",
        subtitle: "threshold · 80",
        accent: "orange",
        alertType: "SMS",
        threshold: 80,
        message: "Alert triggered!"
      }
    };

    const position = screenToFlowPosition({
      x: event.clientX,
      y: event.clientY
    });

    setNodes((current) => [
      ...current,
      {
        id: `${type}-${Date.now()}`,
        type,
        position,
        data: config[type]
      }
    ]);

    setSaved(false);
  };
  const [selected, setSelected] = useState("sensor");
  const onConnect = useCallback((connection: Connection) => {
    setEdges((eds) => addEdge({ ...connection, animated: true }, eds));
    setSaved(false);
  }, [setEdges]);
  const counts = useMemo(() => ({ nodes: nodes.length, connections: edges.length }), [nodes.length, edges.length]);
  const selectedNode = nodes.find((node) => node.id === selectedNodeId);

  const activeMathNode =
    selectedNode?.type === "filter"
      ? selectedNode
      : nodes.find((node) => node.type === "filter");

  const mathOperation = String(
    activeMathNode?.data.operation ?? "Moving Average"
  );

  const mathWindowSize = Number(
    activeMathNode?.data.windowSize ?? 5
  );

  useEffect(() => {
    const validation = findConnectedWorkflow(nodes, edges);
    setWorkflowMessage(validation.message);
    const previousPipelineId = deployedPipelineRef.current;
    if (previousPipelineId) {
      deployedPipelineRef.current = null;
      void fetch(`${API_BASE}/api/pipelines/${encodeURIComponent(previousPipelineId)}`, {
        method: "DELETE"
      }).catch(() => undefined);
      setPipelineId(null);
    }
    if (!validation.workflow) setActionResult(null);
  }, [nodes, edges]);

  const updateSelectedNode = (
    field: keyof PipelineNodeData,
    value: string | number
  ) => {
    if (!selectedNodeId) return;

    setNodes((current) =>
      current.map((node) => {
        if (node.id !== selectedNodeId) return node;

        const updatedData = {
          ...node.data,
          [field]: value
        } as PipelineNodeData;

        if (node.type === "sensor") {
          updatedData.subtitle =
            `${updatedData.sensorType ?? "Temperature"} · ${updatedData.unit ?? "°C"}`;
        }

        if (node.type === "filter") {
          updatedData.subtitle =
            `${updatedData.operation ?? "Moving Average"} · ${updatedData.windowSize ?? 5} samples`;
        }

        if (node.type === "alert") {
          updatedData.subtitle =
            `threshold · ${updatedData.threshold ?? 80}`;
        }

        return {
          ...node,
          data: updatedData
        };
      })
    );

    setSaved(false);
  };


  const addNode = (type: "sensor" | "filter" | "alert") => {
    const id = `${type}-${Date.now()}`;
    const config: Record<string, PipelineNodeData> = {
      sensor: {
        title: "New Sensor",
        subtitle: "temperature · °C",
        accent: "cyan",
        sensorType: "Temperature",
        unit: "°C"
      },
      filter: {
        title: "Math Operation",
        subtitle: "window · 5 samples",
        accent: "violet",
        operation: "Moving Average",
        windowSize: 5
      },
      alert: {
        title: "Action Trigger",
        subtitle: "threshold · 80",
        accent: "orange",
        alertType: "SMS",
        threshold: 80,
        message: "Alert triggered!"
      }
    };
    setNodes((current) => [...current, { id, type, position: { x: 160 + Math.random() * 260, y: 300 + Math.random() * 160 }, data: config[type] }]);
    setSaved(false);
  };


  const deployWorkflow = async () => {
    const validation = findConnectedWorkflow(nodes, edges);
    if (!validation.workflow) {
      setWorkflowMessage(validation.message);
      return;
    }

    setDeploying(true);
    try {
      const compiledNodes = nodes.map((node) => {
        const data = node.data as PipelineNodeData;
        if (node.type === "sensor") {
          const metric = String(data.sensorType ?? "Temperature").toLowerCase().replace(/\s+/g, "_");
          return {
            id: node.id,
            type: node.type,
            data: { ...data, deviceId: String(data.deviceId ?? "turbine-01"), metric }
          };
        }
        if (node.type === "filter") {
          const operation = String(data.operation ?? "Moving Average");
          const mathOperations: Record<string, string> = {
            Scale: "scale",
            Offset: "offset",
            Clamp: "clamp",
            Round: "round",
            "Absolute value": "abs",
            "Celsius to Fahrenheit": "celsius_to_fahrenheit"
          };
          return {
            id: node.id,
            type: node.type,
            data: operation === "Moving Average"
              ? { ...data, operation: undefined, kind: "moving_average", movingAverageWindow: Number(data.windowSize ?? 5) }
              : { ...data, windowSize: undefined, movingAverageWindow: undefined, kind: "math", operation: mathOperations[operation] ?? "scale", factor: Number(data.factor ?? 1.1), offset: Number(data.offset ?? 0), min: Number(data.min ?? 0), max: Number(data.max ?? 100), decimals: Number(data.decimals ?? 2) }
          };
        }
        return {
          id: node.id,
          type: node.type,
          data: { ...data, ruleId: `${node.id}-rule`, comparator: "gt", severity: "warning" }
        };
      });

      const response = await fetch(`${API_BASE}/api/pipelines/compile`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          nodes: compiledNodes,
          edges: edges.map((edge) => ({ id: edge.id, source: edge.source, target: edge.target })),
          deploy: true,
          pipelineId: `nexusflow-${Date.now()}`,
          name: "NexusFlow Visual Pipeline",
          enabled: true,
          autoDispatchAlerts: true
        })
      });
      const body = await response.json() as {
        error?: string;
        pipeline?: { pipelineId?: string };
        compiled?: { summary?: { executionOrder?: string[] } };
      };
      if (!response.ok) throw new Error(body.error ?? `Pipeline deployment failed (${response.status})`);
      const deployedId = body.pipeline?.pipelineId;
      if (!deployedId) throw new Error("Backend did not return a deployed pipeline ID.");
      deployedPipelineRef.current = deployedId;
      setPipelineId(deployedId);
      setWorkflowMessage(`Deployed successfully · execution order: ${(body.compiled?.summary?.executionOrder ?? []).join(" → ")}`);
      setActionResult({
        status: "waiting",
        message: "Pipeline is running on the backend. Send a test reading to exercise the alert rule.",
        value: 0,
        actionType: "Backend pipeline"
      });
      setLastEvent(`Pipeline ${deployedId} deployed`);
    } catch (error) {
      setWorkflowMessage(error instanceof Error ? error.message : "Unable to deploy workflow.");
      setPipelineId(null);
    } finally {
      setDeploying(false);
    }
  };

  const sendTestTelemetry = async () => {
    const sensor = nodes.find((node) => node.type === "sensor");
    const alert = nodes.find((node) => node.type === "alert");
    if (!pipelineId || !sensor || !alert) {
      setWorkflowMessage("Deploy a connected workflow before sending test telemetry.");
      return;
    }
    const sensorData = sensor.data as PipelineNodeData;
    const alertData = alert.data as PipelineNodeData;
    const metric = String(sensorData.sensorType ?? "Temperature").toLowerCase().replace(/\s+/g, "_");
    const threshold = Number(alertData.threshold ?? 80);
    const sampleCount = Math.min(1000, Math.max(5, Math.floor(Number((nodes.find((node) => node.type === "filter")?.data as PipelineNodeData | undefined)?.windowSize ?? 5))));
    const readings = Array.from({ length: sampleCount }, (_, index) => ({
      deviceId: String(sensorData.deviceId ?? "turbine-01"),
      metric,
      value: threshold + 10 + index,
      unit: String(sensorData.unit ?? "celsius"),
      timestamp: new Date(Date.now() + index * 1000).toISOString(),
      location: "factory-floor-a"
    }));
    try {
      const response = await fetch(`${API_BASE}/api/telemetry/batch`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ readings })
      });
      const body = await response.json() as { error?: string; accepted?: number; persisted?: boolean };
      if (!response.ok) throw new Error(body.error ?? `Telemetry ingestion failed (${response.status})`);
      setLastEvent(`Backend accepted ${body.accepted ?? readings.length} test readings`);
      setWorkflowMessage(body.persisted
        ? "Test telemetry persisted to MongoDB and sent through the live pipeline."
        : "Test telemetry processed in live stream mode; MongoDB is currently disconnected.");
    } catch (error) {
      setWorkflowMessage(error instanceof Error ? error.message : "Unable to send test telemetry.");
    }
  };

  const saveGraph = () => {
    try {
      const graph = {
        nodes,
        edges,
        savedAt: new Date().toISOString()
      };

      localStorage.setItem(
        GRAPH_STORAGE_KEY,
        JSON.stringify(graph)
      );

      setSaved(true);
    } catch (error) {
      console.error("Failed to save NexusFlow graph:", error);
      setSaved(false);
      window.alert("Unable to save graph. Please check browser storage.");
    }
  };


  const resetGraph = () => {
    setNodes(initialNodes);
    setEdges(initialEdges);
    localStorage.removeItem(GRAPH_STORAGE_KEY);
    setSaved(false);
  };

  return <div className="app-shell">
    <header className="topbar">
      <a className="brand" href="#"><span className="brand-mark"><Workflow size={19} /></span><span>NEXUS<span className="brand-accent">FLOW</span><small>TELEMETRY STUDIO</small></span></a>
      <div className="topbar-center"><span className="live-indicator" /> WORKSPACE <b>/</b> UNTITLED PIPELINE</div>
      <div className="topbar-actions"><span className="draft-label">{pipelineId ? "PIPELINE DEPLOYED" : "WORKSPACE DRAFT"}</span><button className="reset-button" onClick={resetGraph}>Reset starter</button><button className="reset-button" onClick={() => void deployWorkflow()} disabled={deploying}>{deploying ? "Deploying…" : "Deploy workflow"}</button><button className="save-button" onClick={saveGraph}><Save size={15} /> {saved ? "Saved locally" : "Save graph"}</button></div>
    </header>
    <main className="workspace">
      <aside className="sidebar">
        <div className="sidebar-heading">PIPELINE BUILDER <span>01</span></div>
        <p className="sidebar-copy">Build a flow by adding nodes and connecting their ports.</p>
        <div className="palette-label">NODE LIBRARY</div>
        <button
          draggable
          onDragStart={(event) => onDragStart(event, "sensor")}
          className={selected === "sensor" ? "palette-item active" : "palette-item"}
          onClick={() => { setSelected("sensor"); addNode("sensor"); }}
        >
          <span className="palette-icon cyan"><Radio size={17} /></span>
          <span><b>Data source</b><small>Sensor telemetry input</small></span>
          <Plus size={15} />
        </button>
        <button
          draggable
          onDragStart={(event) => onDragStart(event, "filter")}
          className={selected === "filter" ? "palette-item active" : "palette-item"}
          onClick={() => { setSelected("filter"); addNode("filter"); }}
        >
          <span className="palette-icon violet"><Gauge size={17} /></span>
          <span><b>Math & filter</b><small>Transform measurements</small></span>
          <Plus size={15} />
        </button>
        <button
          draggable
          onDragStart={(event) => onDragStart(event, "alert")}
          className={selected === "alert" ? "palette-item active" : "palette-item"}
          onClick={() => { setSelected("alert"); addNode("alert"); }}
        >
          <span className="palette-icon orange"><AlertTriangle size={17} /></span>
          <span><b>Action trigger</b><small>Alerts and actions</small></span>
          <Plus size={15} />
        </button>
        {selectedNode && (
          <div className="node-config">
            <div className="sidebar-divider" />
            <div className="sidebar-heading">
              NODE CONFIGURATION
              <span>EDIT</span>
            </div>

            <p className="sidebar-copy">
              Configure the selected {selectedNode.type} node.
            </p>

            <label className="config-label">Node name</label>
            <input
              className="config-input"
              type="text"
              value={String(selectedNode.data.title ?? "")}
              onChange={(event) =>
                updateSelectedNode("title", event.target.value)
              }
            />

            {selectedNode.type === "sensor" && (
              <>
                <label className="config-label">Device ID</label>
                <input
                  className="config-input"
                  type="text"
                  value={String(selectedNode.data.deviceId ?? "turbine-01")}
                  onChange={(event) => updateSelectedNode("deviceId", event.target.value)}
                />
                <label className="config-label">Sensor type</label>
                <select
                  className="config-input"
                  value={String(selectedNode.data.sensorType ?? "Temperature")}
                  onChange={(event) =>
                    updateSelectedNode("sensorType", event.target.value)
                  }
                >
                  <option value="Temperature">Temperature</option>
                  <option value="Humidity">Humidity</option>
                  <option value="Pressure">Pressure</option>
                </select>

                <label className="config-label">Measurement unit</label>
                <input
                  className="config-input"
                  type="text"
                  value={String(selectedNode.data.unit ?? "")}
                  onChange={(event) =>
                    updateSelectedNode("unit", event.target.value)
                  }
                />
              </>
            )}

            {selectedNode.type === "filter" && (
              <>
                <label className="config-label">Operation</label>
                <select
                  className="config-input"
                  value={String(selectedNode.data.operation ?? "Moving Average")}
                  onChange={(event) =>
                    updateSelectedNode("operation", event.target.value)
                  }
                >
                  <option value="Moving Average">Moving Average</option>
                  <option value="Scale">Scale</option>
                  <option value="Offset">Offset</option>
                  <option value="Clamp">Clamp</option>
                  <option value="Round">Round</option>
                  <option value="Absolute value">Absolute value</option>
                  <option value="Celsius to Fahrenheit">Celsius to Fahrenheit</option>
                </select>

                {String(selectedNode.data.operation ?? "Moving Average") === "Moving Average" ? (
                  <>
                    <label className="config-label">Window size</label>
                    <input
                      className="config-input"
                      type="number"
                      min="1"
                      max="1000"
                      value={Number(selectedNode.data.windowSize ?? 5)}
                      onChange={(event) => updateSelectedNode("windowSize", Number(event.target.value))}
                    />
                  </>
                ) : null}
                {String(selectedNode.data.operation) === "Scale" ? (
                  <>
                    <label className="config-label">Scale factor</label>
                    <input className="config-input" type="number" step="0.1" value={Number(selectedNode.data.factor ?? 1.1)} onChange={(event) => updateSelectedNode("factor", Number(event.target.value))} />
                  </>
                ) : null}
                {String(selectedNode.data.operation) === "Offset" ? (
                  <>
                    <label className="config-label">Offset amount</label>
                    <input className="config-input" type="number" step="0.1" value={Number(selectedNode.data.offset ?? 0)} onChange={(event) => updateSelectedNode("offset", Number(event.target.value))} />
                  </>
                ) : null}
                {String(selectedNode.data.operation) === "Clamp" ? (
                  <>
                    <label className="config-label">Minimum</label>
                    <input className="config-input" type="number" value={Number(selectedNode.data.min ?? 0)} onChange={(event) => updateSelectedNode("min", Number(event.target.value))} />
                    <label className="config-label">Maximum</label>
                    <input className="config-input" type="number" value={Number(selectedNode.data.max ?? 100)} onChange={(event) => updateSelectedNode("max", Number(event.target.value))} />
                  </>
                ) : null}
                {String(selectedNode.data.operation) === "Round" ? (
                  <>
                    <label className="config-label">Decimal places</label>
                    <input className="config-input" type="number" min="0" max="8" value={Number(selectedNode.data.decimals ?? 2)} onChange={(event) => updateSelectedNode("decimals", Number(event.target.value))} />
                  </>
                ) : null}
              </>
            )}

            {selectedNode.type === "alert" && (
              <>
                <label className="config-label">Alert type</label>
                <select
                  className="config-input"
                  value={String(selectedNode.data.alertType ?? "SMS")}
                  onChange={(event) =>
                    updateSelectedNode("alertType", event.target.value)
                  }
                >
                  <option value="SMS">SMS</option>
                  <option value="Email">Email</option>
                  <option value="Webhook">Webhook</option>
                </select>

                <label className="config-label">Threshold</label>
                <input
                  className="config-input"
                  type="number"
                  value={Number(selectedNode.data.threshold ?? 80)}
                  onChange={(event) =>
                    updateSelectedNode("threshold", Number(event.target.value))
                  }
                />

                <label className="config-label">Alert message</label>
                <input
                  className="config-input"
                  type="text"
                  value={String(selectedNode.data.message ?? "")}
                  onChange={(event) =>
                    updateSelectedNode("message", event.target.value)
                  }
                />
              </>
            )}

            <button
              className="reset-button config-close"
              onClick={() => setSelectedNodeId(null)}
            >
              Close configuration
            </button>
          </div>
        )}
        <div className="sidebar-divider" />
        <div className="sidebar-heading">WORKSPACE STATUS</div>
        <div className="status-card"><div><span>Canvas nodes</span><b>{counts.nodes.toString().padStart(2, "0")}</b></div><div><span>Connections</span><b>{counts.connections.toString().padStart(2, "0")}</b></div><div><span>API status</span><b className={apiStatus === "online" ? "" : "offline"}>{apiStatus.toUpperCase()}</b></div></div>
        <div className="sidebar-note"><Database size={15} /><span>BACKEND CONNECTION<br /><b>{apiMessage}</b></span></div>
      </aside>
      <section className="canvas-section">
        <div className="canvas-toolbar"><div><span className="eyebrow">VISUAL WORKFLOW</span><h1>Pipeline canvas</h1></div><div className="canvas-meta"><span><i className="legend-dot cyan-dot" /> SOURCE</span><span><i className="legend-dot violet-dot" /> PROCESS</span><span><i className="legend-dot orange-dot" /> ACTION</span></div></div>
        <div
          className="flow-wrap"
          onDrop={onDrop}
          onDragOver={onDragOver}
        >
          <ReactFlow
            nodes={nodes}
            edges={edges}
            onNodeClick={(_, node) => setSelectedNodeId(node.id)} deleteKeyCode={["Backspace", "Delete"]} onNodesChange={(changes) => { onNodesChange(changes); setSaved(false); }} onEdgesChange={(changes) => { onEdgesChange(changes); setSaved(false); }} onConnect={onConnect} nodeTypes={nodeTypes} fitView fitViewOptions={{ padding: 0.25 }} minZoom={0.25} maxZoom={1.5} proOptions={{ hideAttribution: true }}>
            <Background color="#253244" gap={22} size={1} />
            <Controls />
            <MiniMap nodeColor={(node) => node.type === "sensor" ? "#36c9e8" : node.type === "filter" ? "#9a82f5" : "#f5a45b"} maskColor="rgba(5, 10, 18, 0.72)" />
          </ReactFlow>
          <div className="canvas-hint"><Activity size={14} /> Drag nodes to arrange · Connect ports to create a flow</div>
        </div>

        <TelemetryChart
          readings={telemetryData}
          operation={mathOperation}
          windowSize={mathWindowSize}
        />
        <div className="telemetry-panel">
          <div className="telemetry-heading">
            <div>
              <span className="eyebrow">ACTION TRIGGER</span>
              <h2>Execution status</h2>
            </div>

            <span>
              {!actionResult
                ? "INCOMPLETE"
                : actionResult.status === "triggered"
                  ? "TRIGGERED"
                  : "WAITING"}
            </span>
          </div>

          {actionResult && (
            <div className="telemetry-stats">
              <div className="telemetry-stat">
                <span>Calculated value</span>
                <strong>{actionResult.value.toFixed(2)}</strong>
              </div>

              <div className="telemetry-stat">
                <span>Configured action</span>
                <strong>{actionResult.actionType}</strong>
              </div>

              <div className="telemetry-stat">
                <span>Threshold</span>
                <strong>
                  {String(
                    nodes.find((node) => node.type === "alert")?.data.threshold ?? 80
                  )}
                </strong>
              </div>
            </div>
          )}

          <p className="sidebar-copy">
            {actionResult?.status === "triggered"
              ? actionResult.message
              : actionResult
                ? actionResult.message
                : workflowMessage}
          </p>
          <div className="topbar-actions">
            <button className="reset-button" onClick={() => void sendTestTelemetry()} disabled={!pipelineId}>Send test telemetry</button>
            <span className="draft-label">{pipelineId ? `ID: ${pipelineId}` : "Not deployed"}</span>
          </div>
          <p className="sidebar-copy">{lastEvent}</p>
        </div>
        <footer className="canvas-footer"><span><Cpu size={14} /> NEXUSFLOW GRAPH EDITOR</span><span>{counts.nodes} NODES <b>·</b> {counts.connections} EDGES <b>·</b> {pipelineId ? "BACKEND DEPLOYED" : "LOCAL DRAFT"}</span></footer>
      </section>
    </main>
  </div >;
}

export default function App() {
  return <ReactFlowProvider><Studio /></ReactFlowProvider>;
}
