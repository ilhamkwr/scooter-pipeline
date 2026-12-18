import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ReactFlow,
  Controls,
  MiniMap,
  Handle,
  Position,
  addEdge,
  useNodesState,
  useEdgesState,
  useReactFlow,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { api } from "../api";

const CATEGORY_ORDER = ["source", "transform", "quality", "sink"];

const CATEGORY_LABEL = {
  source: "Source",
  transform: "Transform",
  quality: "Quality",
  sink: "Sink",
};

function defaultConfig(schema) {
  const out = {};
  const props = schema?.properties || {};
  const required = new Set(schema?.required || []);
  for (const [key, sub] of Object.entries(props)) {
    if (sub.anyOf) {
      out[key] = defaultConfig(sub.anyOf[0]);
      continue;
    }
    if (sub.default !== undefined) {
      out[key] = sub.default;
      continue;
    }
    const t = sub.type;
    if (t === "object") out[key] = defaultConfig(sub);
    else if (t === "array") out[key] = [];
    else if (t === "boolean") out[key] = false;
    else if (t === "integer" || t === "number") out[key] = 0;
    else if (required.has(key)) out[key] = "";
  }
  return out;
}

function summarize(type, config) {
  const c = config || {};
  switch (type) {
    case "source.file":
      return c.file_id ? "file terupload" : "belum ada file";
    case "transform.filter":
      return c.condition || "tanpa kondisi";
    case "transform.select":
      return Array.isArray(c.columns) ? c.columns.join(", ") : "";
    case "transform.aggregate": {
      const group = (c.group_by || []).join(", ");
      const aggs = (c.aggregations || []).map((a) => `${a.fn}(${a.column})`).join(", ");
      return `${group ? "GROUP BY " + group + " · " : ""}${aggs}`;
    }
    case "quality.validate":
      return `${(c.rules || []).length} rule · ${c.action || "quarantine"}`;
    case "quality.profile":
      return "profile kolom";
    case "sink.parquet":
      return "parquet";
    case "sink.excel":
      return "excel";
    case "sink.file":
      return "file";
    default:
      return "";
  }
}

function ScouterNode({ data, selected }) {
  const category = CATEGORY_LABEL[data.category] || data.category;
  return (
    <div className={`snode ${selected ? "selected" : ""}`}>
      <Handle type="target" position={Position.Left} className="handle" />
      <div className="snode-head">
        <span className="snode-dot" />
        <span className="snode-title">{data.label}</span>
        {data.status && <span className={`pill ${data.status}`}>{data.status}</span>}
      </div>
      <div className="snode-type">{category} · {data.type}</div>
      {data.summary && <div className="snode-summary">{data.summary}</div>}
      <Handle type="source" position={Position.Right} className="handle" />
    </div>
  );
}

const nodeTypes = { scouter: ScouterNode };

function Field({ label, schema, value, onChange }) {
  if (!schema) return null;
  const base = schema.anyOf && !schema.properties ? schema.anyOf[0] : schema;
  if (base.anyOf && !base.properties) return <Field label={label} schema={base.anyOf[0]} value={value} onChange={onChange} />;

  const type = base.type;
  if (type === "object") {
    return (
      <label className="field">
        <span className="field-label">{label}</span>
        <textarea
          className="input mono"
          rows={3}
          value={JSON.stringify(value ?? {}, null, 2)}
          onChange={(e) => {
            try {
              onChange(JSON.parse(e.target.value));
            } catch {
              /* biarkan user mengetik */
            }
          }}
        />
      </label>
    );
  }
  if (type === "array" && base.items?.type === "object") {
    const items = Array.isArray(value) ? value : [];
    const itemProps = base.items.properties || {};
    return (
      <div className="field">
        <span className="field-label">{label}</span>
        {items.map((item, i) => (
          <div className="object-row" key={i}>
            {Object.entries(itemProps).map(([k, sub]) => (
              <Field
                key={k}
                label={k}
                schema={sub}
                value={item?.[k]}
                onChange={(v) => {
                  const next = items.slice();
                  next[i] = { ...(next[i] || {}), [k]: v };
                  onChange(next);
                }}
              />
            ))}
            <button type="button" className="btn ghost tiny" onClick={() => onChange(items.filter((_, j) => j !== i))}>
              Hapus
            </button>
          </div>
        ))}
        <button type="button" className="btn ghost tiny" onClick={() => onChange([...items, defaultConfig(base.items)])}>
          Tambah
        </button>
      </div>
    );
  }
  if (type === "array") {
    const text = Array.isArray(value) ? value.join(", ") : "";
    return (
      <label className="field">
        <span className="field-label">{label}</span>
        <textarea
          className="input"
          rows={2}
          value={text}
          onChange={(e) => onChange(e.target.value.split(",").map((s) => s.trim()).filter(Boolean))}
        />
      </label>
    );
  }
  if (type === "boolean") {
    return (
      <label className="field checkbox">
        <input type="checkbox" checked={!!value} onChange={(e) => onChange(e.target.checked)} />
        <span>{label}</span>
      </label>
    );
  }
  if (base.enum) {
    return (
      <label className="field">
        <span className="field-label">{label}</span>
        <select className="input" value={value ?? ""} onChange={(e) => onChange(e.target.value)}>
          <option value="">Pilih</option>
          {base.enum.map((o) => (
            <option key={o} value={o}>
              {o}
            </option>
          ))}
        </select>
      </label>
    );
  }
  if (type === "integer" || type === "number") {
    return (
      <label className="field">
        <span className="field-label">{label}</span>
        <input
          className="input"
          type="number"
          value={value ?? ""}
          onChange={(e) => onChange(e.target.value === "" ? "" : Number(e.target.value))}
        />
      </label>
    );
  }
  return (
    <label className="field">
      <span className="field-label">{label}</span>
      <input className="input" value={value ?? ""} onChange={(e) => onChange(e.target.value)} />
    </label>
  );
}

function ConfigPanel({ node, entry, connections, onChange, onUpload, onClose }) {
  if (!node) {
    return (
      <div className="panel config empty">
        <div className="panel-title">Config</div>
        <div className="hint">Pilih node di canvas untuk mengubah konfigurasi.</div>
      </div>
    );
  }
  const schema = entry?.config_schema || {};
  const props = schema.properties || {};
  return (
    <div className="panel config">
      <div className="panel-head">
        <div>
          <div className="panel-title">{node.data.label}</div>
          <div className="panel-sub mono">{node.data.type}</div>
        </div>
        <button className="btn ghost tiny" onClick={onClose}>
          Tutup
        </button>
      </div>
      {entry?.description && <p className="hint">{entry.description}</p>}

      {node.data.type === "source.file" && (
        <div className="field">
          <span className="field-label">File input</span>
          <input
            className="input"
            type="file"
            onChange={(e) => e.target.files?.[0] && onUpload(e.target.files[0])}
          />
          <div className="hint">
            {node.data.config.file_id ? `Terpasang: ${node.data.config.file_id}` : "Belum ada file"}
          </div>
        </div>
      )}

      {Object.entries(props).map(([key, sub]) => {
        if (key === "file_id") return null;
        if (key === "connection_id" || key === "connection") {
          return (
            <label className="field" key={key}>
              <span className="field-label">{sub.title || key}</span>
              <select
                className="input"
                value={node.data.config[key] ?? ""}
                onChange={(e) => onChange({ [key]: e.target.value })}
              >
                <option value="">Pilih</option>
                {connections.map((c) => (
                  <option key={c.id} value={c.id}>
                    {c.name || c.id}
                  </option>
                ))}
              </select>
            </label>
          );
        }
        return (
          <Field
            key={key}
            label={sub.title || key}
            schema={sub}
            value={node.data.config[key]}
            onChange={(v) => onChange({ [key]: v })}
          />
        );
      })}
    </div>
  );
}

function Palette({ catalog, onAdd }) {
  const groups = useMemo(() => {
    const m = {};
    for (const n of catalog) (m[n.category] = m[n.category] || []).push(n);
    return m;
  }, [catalog]);

  return (
    <div className="palette-scroll">
      {Object.entries(groups).sort(([a], [b]) => CATEGORY_ORDER.indexOf(a) - CATEGORY_ORDER.indexOf(b)).map(([cat, items]) => (
        <div className="palette-group" key={cat}>
          <div className="palette-cat">
            {CATEGORY_LABEL[cat] || cat}
          </div>
          {items.map((n) => (
            <button
              key={n.type}
              className="palette-item"
              draggable
              onClick={() => onAdd(n.type)}
              onDragStart={(e) => e.dataTransfer.setData("application/node", n.type)}
            >
              <span className="palette-name">{n.title}</span>
              <span className="palette-type mono">{n.type}</span>
            </button>
          ))}
        </div>
      ))}
    </div>
  );
}

function FlowBridge({ onReady }) {
  const rf = useReactFlow();
  useEffect(() => {
    onReady(rf);
  }, [rf, onReady]);
  return null;
}

function Table({ preview }) {
  const columns = preview.columns || [];
  const rows = preview.rows || [];
  return (
    <div className="table-wrap small">
      <table className="table">
        <thead>
          <tr>
            {columns.map((c) => (
              <th key={c}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, i) => (
            <tr key={i}>
              {columns.map((c) => (
                <td key={c}>{formatCell(row[c])}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      <div className="hint">
        {preview.row_count ?? rows.length} baris
        {preview.truncated ? " (truncated)" : ""}
      </div>
    </div>
  );
}

function formatCell(v) {
  if (v === null || v === undefined) return <span className="muted">null</span>;
  if (typeof v === "object") return <span className="mono">{JSON.stringify(v)}</span>;
  return String(v);
}

function RunDrawer({ runId, onClose }) {
  const [run, setRun] = useState(null);
  const [selectedId, setSelectedId] = useState(null);
  const [tab, setTab] = useState("preview");
  const [preview, setPreview] = useState(null);
  const [log, setLog] = useState("");
  const [err, setErr] = useState("");

  const terminal = run && ["success", "failed", "cancelled"].includes(run.status);

  useEffect(() => {
    let cancelled = false;
    let timer = null;
    async function tick() {
      if (cancelled) return;
      try {
        const d = await api.runDetail(runId);
        if (cancelled) return;
        setRun(d);
        setSelectedId((cur) => cur || d.nodes?.[0]?.node_id || null);
        if (!["success", "failed", "cancelled"].includes(d.status)) timer = setTimeout(tick, 2500);
      } catch (e) {
        if (!cancelled) {
          setErr(e.message);
          timer = setTimeout(tick, 3000);
        }
      }
    }
    tick();
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [runId]);

  useEffect(() => {
    if (!run || !selectedId) return;
    setPreview(null);
    setLog("");
    setErr("");
    api.nodePreview(runId, selectedId).then(setPreview).catch((e) => setErr(e.message));
    api.nodeLogs(runId, selectedId).then((r) => setLog(r.log)).catch(() => {});
  }, [runId, selectedId, run?.requested_at]);

  const selected = run?.nodes?.find((n) => n.node_id === selectedId) || null;

  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <div className="panel-head drawer-head">
          <div>
            <div className="panel-title">Run {runId.slice(0, 8)}</div>
            <div className="panel-sub">{run ? `status: ${run.status}` : "memuat..."}</div>
          </div>
          <div className="drawer-actions">
            {run?.status === "failed" && (
              <button
                className="btn ghost tiny"
                onClick={async () => {
                  try {
                    const r = await api.retry(runId);
                    setRun({ ...run, id: r.id, status: r.status, nodes: [] });
                    setSelectedId(null);
                  } catch (e) {
                    setErr(e.message);
                  }
                }}
              >
                Retry
              </button>
            )}
            <button className="btn ghost tiny" onClick={onClose}>
              Tutup
            </button>
          </div>
        </div>
        {err && <div className="error">{err}</div>}
        <div className="drawer-body">
          <aside className="run-nodes">
            {(run?.nodes || []).map((n) => (
              <button
                key={n.node_id}
                className={`run-node ${selectedId === n.node_id ? "active" : ""}`}
                onClick={() => setSelectedId(n.node_id)}
              >
                <span className={`dot ${n.status}`} />
                <span className="rn-title">{n.node_id}</span>
                <span className="rn-meta">{n.node_type}</span>
                <span className="rn-rows">{n.rows ?? "-"} baris</span>
              </button>
            ))}
            {!run?.nodes?.length && <div className="hint">Menunggu node mulai...</div>}
          </aside>
          <section className="run-detail">
            {selected ? (
              <>
                <div className="tabs">
                  <button className={tab === "preview" ? "active" : ""} onClick={() => setTab("preview")}>
                    Preview
                  </button>
                  <button className={tab === "logs" ? "active" : ""} onClick={() => setTab("logs")}>
                    Logs
                  </button>
                  <button className={tab === "artifacts" ? "active" : ""} onClick={() => setTab("artifacts")}>
                    Artifacts
                  </button>
                </div>
                <div className="run-node-meta">
                  <span className={`pill ${selected.status}`}>{selected.status}</span>
                  <span className="hint">
                    {selected.rows ?? "-"} baris · {(selected.schema || []).length} kolom
                  </span>
                </div>
                {tab === "preview" &&
                  (preview ? (
                    <Table preview={preview} />
                  ) : (
                    <div className="hint">Memuat preview...</div>
                  ))}
                {tab === "logs" && <pre className="log">{log || "-"}</pre>}
                {tab === "artifacts" && (
                  <ul className="artifact-list">
                    {(selected.artifacts || []).map((a, i) => (
                      <li key={i}>
                        <span>{a.file_name || a.path}</span>
                        <button
                          className="btn ghost tiny"
                          onClick={() => api.downloadArtifact(runId, a.path, a.file_name)}
                        >
                          Download
                        </button>
                      </li>
                    ))}
                    {!(selected.artifacts || []).length && <li className="hint">Tidak ada artifact untuk node ini.</li>}
                  </ul>
                )}
              </>
            ) : (
              <div className="hint">Pilih node untuk melihat preview/logs.</div>
            )}
          </section>
        </div>
      </div>
    </div>
  );
}

export default function Editor({ pipelineId, initialName, onBack, onExit }) {
  const [nodes, setNodes, onNodesChange] = useNodesState([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState([]);
  const [selectedId, setSelectedId] = useState(null);
  const [catalog, setCatalog] = useState([]);
  const [connections, setConnections] = useState([]);
  const [name, setName] = useState(initialName || "Untitled pipeline");
  const [currentId, setCurrentId] = useState(pipelineId);
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const [runId, setRunId] = useState(null);
  const [dirty, setDirty] = useState(false);
  const rfRef = useRef(null);

  const catalogByType = useMemo(
    () => Object.fromEntries(catalog.map((n) => [n.type, n])),
    [catalog]
  );

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const [cat, conns] = await Promise.all([
          api.catalog(),
          api.connections().catch(() => []),
        ]);
        if (cancelled) return;
        setCatalog(cat.nodes || []);
        setConnections(conns || []);
        if (pipelineId) {
          const p = await api.pipeline(pipelineId);
          if (cancelled) return;
          setName(p.name || "Untitled pipeline");
          const spec = p.current?.spec || { nodes: [], edges: [] };
          const byType = Object.fromEntries((cat.nodes || []).map((n) => [n.type, n]));
          setNodes(
            (spec.nodes || []).map((n, i) => ({
              id: n.id,
              type: "scouter",
              position: { x: 70 + (i % 4) * 290, y: 140 + Math.floor(i / 4) * 190 },
              data: {
                type: n.type,
                label: byType[n.type]?.title || n.type,
                category: byType[n.type]?.category || "transform",
                config: n.config || {},
                summary: summarize(n.type, n.config || {}),
              },
            }))
          );
          setEdges(
            (spec.edges || []).map((e) => ({
              id: e.id || `e-${e.source}-${e.target}`,
              source: e.source,
              target: e.target,
            }))
          );
        }
      } catch (err) {
        if (!cancelled) setNotice(err.message);
      }
    })();
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const addNode = useCallback(
    (type, position) => {
      const entry = catalogByType[type];
      if (!entry) return;
      const config = defaultConfig(entry.config_schema);
      const id = `n_${Math.random().toString(36).slice(2, 9)}`;
      setNodes((ns) => [
        ...ns,
        {
          id,
          type: "scouter",
          position: position || { x: 180 + Math.random() * 320, y: 180 + Math.random() * 220 },
          data: {
            type,
            label: entry.title,
            category: entry.category,
            config,
            summary: summarize(type, config),
          },
        },
      ]);
      setSelectedId(id);
      setDirty(true);
    },
    [catalogByType, setNodes]
  );

  const onDrop = useCallback(
    (e) => {
      e.preventDefault();
      const type = e.dataTransfer.getData("application/node");
      if (!type || !rfRef.current) return;
      const pos = rfRef.current.screenToFlowPosition({ x: e.clientX, y: e.clientY });
      addNode(type, pos);
    },
    [addNode]
  );

  const onConnect = useCallback(
    (params) => {
      setEdges((es) => addEdge({ ...params, id: `e-${params.source}-${params.target}-${Date.now()}` }, es));
      setDirty(true);
    },
    [setEdges]
  );

  const updateConfig = (patch) => {
    if (!selectedId) return;
    setNodes((ns) =>
      ns.map((n) => {
        if (n.id !== selectedId) return n;
        const config = { ...(n.data.config || {}), ...patch };
        return { ...n, data: { ...n.data, config, summary: summarize(n.data.type, config) } };
      })
    );
    setDirty(true);
  };

  const uploadFileForNode = async (file) => {
    try {
      const res = await api.uploadFile(file);
      updateConfig({ file_id: res.id });
      setNotice(`Uploaded ${res.filename || file.name}`);
    } catch (err) {
      setNotice(err.message);
    }
  };

  const buildSpec = () => ({
    id: currentId || `pipe-${Date.now()}`,
    name,
    nodes: nodes.map((n) => ({ id: n.id, type: n.data.type, config: n.data.config || {} })),
    edges: edges.map((e) => ({ id: e.id, source: e.source, target: e.target })),
  });

  async function save() {
    setBusy(true);
    setNotice("");
    try {
      if (currentId) {
        await api.saveDraft(currentId, buildSpec());
        setNotice("Draft disimpan");
      } else {
        const created = await api.createPipeline(name || "Untitled pipeline", buildSpec());
        setCurrentId(created.id);
        setNotice("Draft disimpan (pipeline baru)");
      }
      setDirty(false);
    } catch (err) {
      setNotice(err.message);
    } finally {
      setBusy(false);
    }
  }

  async function ensureSaved() {
    if (currentId) return true;
    await save();
    return Boolean(currentId);
  }

  async function validate() {
    setBusy(true);
    setNotice("");
    try {
      if (!(await ensureSaved())) return;
      const r = await api.validate(currentId);
      if (r.valid) setNotice(`Valid. ${(r.warnings || []).length} peringatan`);
      else setNotice(`Invalid: ${(r.errors || []).map((e) => e.message || e).join("; ")}`);
    } catch (err) {
      setNotice(err.message);
    } finally {
      setBusy(false);
    }
  }

  async function publish() {
    setBusy(true);
    setNotice("");
    try {
      if (!(await ensureSaved())) return;
      const r = await api.publish(currentId);
      setNotice(`Published v${r.version} (${r.dag_id})`);
    } catch (err) {
      setNotice(err.message);
    } finally {
      setBusy(false);
    }
  }

  async function startRun() {
    setBusy(true);
    setNotice("");
    try {
      if (!(await ensureSaved())) return;
      const r = await api.runPipeline(currentId);
      setRunId(r.id);
      setNotice("Run dijalankan");
    } catch (err) {
      setNotice(err.message);
    } finally {
      setBusy(false);
    }
  }

  const selected = nodes.find((n) => n.id === selectedId) || null;

  return (
    <div className="editor">
      <aside className="palette">
        <div className="panel-head">
          <div>
            <div className="panel-title">{name || "Pipeline"}</div>
            <div className="panel-sub mono">{currentId ? currentId : "belum disimpan"}</div>
          </div>
          <button className="btn ghost tiny" onClick={onBack} title="Kembali" aria-label="Kembali ke daftar pipeline">
            ←
          </button>
        </div>
        <Palette catalog={catalog} onAdd={(type) => addNode(type)} />
      </aside>

      <div className="canvas-wrap">
        <div className="toolbar">
          <label className="name-field">
            <span>Nama</span>
            <input
              className="input name-input"
              aria-label="Nama pipeline"
              value={name}
              placeholder="Nama pipeline"
              onChange={(e) => {
                setName(e.target.value);
                setDirty(true);
              }}
            />
          </label>
          <button className="btn ghost tiny" onClick={save} disabled={busy}>
            Simpan draft
          </button>
          <button className="btn tiny" onClick={validate} disabled={busy}>
            Validasi
          </button>
          <button className="btn tiny" onClick={publish} disabled={busy}>
            Publish
          </button>
          <button className="btn primary tiny" onClick={startRun} disabled={busy}>
            Jalankan
          </button>
          {dirty && <span className="dirty">ada perubahan belum disimpan</span>}
        </div>
        {notice && <div className="notice">{notice}</div>}
        <div className="flow" onDrop={onDrop} onDragOver={(e) => e.preventDefault()}>
          <ReactFlow
            nodes={nodes}
            edges={edges}
            onNodesChange={(changes) => {
              onNodesChange(changes);
              if (changes.some((change) => change.type === "remove" || change.type === "position" || change.type === "replace")) {
                setDirty(true);
              }
            }}
            onEdgesChange={(changes) => {
              onEdgesChange(changes);
              if (changes.some((change) => ["add", "remove", "replace"].includes(change.type))) {
                setDirty(true);
              }
            }}
            onConnect={onConnect}
            onNodeClick={(e, n) => setSelectedId(n.id)}
            onPaneClick={() => setSelectedId(null)}
            nodeTypes={nodeTypes}
            fitView
            fitViewOptions={{ padding: 0.18, minZoom: 0.72, maxZoom: 1 }}
          >
            <FlowBridge onReady={(rf) => (rfRef.current = rf)} />
            <Controls />
            <MiniMap />
          </ReactFlow>
          {!nodes.length && (
            <div className="canvas-empty">
              <div>
                <strong>Canvas kosong</strong>
                <div className="hint">Klik node di palet atau seret ke canvas.</div>
              </div>
            </div>
          )}
        </div>
      </div>

      <ConfigPanel
        node={selected}
        entry={selected ? catalogByType[selected.data.type] : null}
        connections={connections}
        onChange={updateConfig}
        onUpload={uploadFileForNode}
        onClose={() => setSelectedId(null)}
      />

      {runId && <RunDrawer runId={runId} onClose={() => setRunId(null)} />}
    </div>
  );
}
