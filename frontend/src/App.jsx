import React, { useCallback, useEffect, useState } from "react";
import { api, setToken, getToken } from "./api";
import Editor from "./components/Editor";

function Login({ onSuccess }) {
  const [email, setEmail] = useState("admin@example.com");
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);

  async function submit(e) {
    e.preventDefault();
    setBusy(true);
    setError("");
    try {
      const res = await api.login(email, password);
      setToken(res.access_token);
      onSuccess();
    } catch (err) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="login-wrap">
      <form className="login-card" onSubmit={submit}>
        <div className="login-brand">Scooter Pipeline</div>
        <label className="field">
          <span className="field-label">Email</span>
          <input className="input" type="email" value={email} onChange={(e) => setEmail(e.target.value)} required />
        </label>
        <label className="field">
          <span className="field-label">Password</span>
          <input className="input" type="password" value={password} onChange={(e) => setPassword(e.target.value)} required />
        </label>
        {error && <div className="error">{error}</div>}
        <button className="btn primary full" disabled={busy}>{busy ? "Masuk..." : "Masuk"}</button>
      </form>
    </div>
  );
}

export default function App() {
  const [authed, setAuthed] = useState(() => Boolean(getToken()));
  const [view, setView] = useState({ type: "list" });
  const [pipelines, setPipelines] = useState([]);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    setError("");
    try {
      setPipelines(await api.pipelines());
    } catch (err) {
      if (err.status === 401) {
        setToken("");
        setAuthed(false);
      } else {
        setError(err.message);
      }
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (authed) load();
  }, [authed, load]);

  const onLogin = () => setAuthed(true);

  if (!authed) return <Login onSuccess={onLogin} />;

  if (view.type === "edit" || view.type === "new") {
    return (
      <Editor
        pipelineId={view.type === "edit" ? view.id : null}
        initialName={view.type === "new" ? "Untitled pipeline" : ""}
        onBack={() => {
          setView({ type: "list" });
          load();
        }}
        onCreated={(id) => setView({ type: "edit", id })}
        onExit={() => {
          setToken("");
          setAuthed(false);
        }}
      />
    );
  }

  return (
    <div className="app">
      <aside className="sidebar">
        <div className="brand">Scooter <span>Pipeline</span></div>
        <button
          className="btn primary full"
          onClick={() => setView({ type: "new" })}
        >
          + New pipeline
        </button>
        <div className="sidebar-label">Pipelines</div>
        <div className="sidebar-count">{pipelines.length} total</div>
        <div className="spacer" />
        <button className="btn ghost small" onClick={() => { setToken(""); setAuthed(false); }}>
          Keluar
        </button>
      </aside>

      <main className="content">
        <header className="content-head">
          <div>
            <h1>Pipelines</h1>
            <p className="hint">Susun node di canvas, simpan draft, publish, lalu jalankan.</p>
          </div>
          <button className="btn primary" onClick={() => setView({ type: "new" })}>
            + New pipeline
          </button>
        </header>

        {error && <div className="error">{error}</div>}
        {loading && <div className="hint">Memuat...</div>}

        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Nama</th>
                <th>ID</th>
                <th>Version</th>
                <th>Nodes</th>
                <th>Status</th>
                <th>Last run</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {pipelines.map((p) => (
                <tr key={p.id}>
                  <td>
                    <button className="link" onClick={() => setView({ type: "edit", id: p.id })}>
                      {p.name}
                    </button>
                    <div className="hint">{p.description}</div>
                  </td>
                  <td className="mono">{p.id}</td>
                  <td>{p.current_version}</td>
                  <td>{p.node_count}</td>
                  <td>
                    <span className={`pill ${p.status || "unknown"}`}>{p.status || "unknown"}</span>
                  </td>
                  <td>
                    {p.last_run ? (
                      <span className={`pill ${p.last_run.status}`}>{p.last_run.status}</span>
                    ) : (
                      <span className="hint">-</span>
                    )}
                  </td>
                  <td className="right">
                    <button className="btn ghost small" onClick={() => setView({ type: "edit", id: p.id })}>
                      Buka
                    </button>{" "}
                    <button
                      className="btn danger ghost small"
                      onClick={async () => {
                        if (!window.confirm(`Hapus pipeline ${p.name}?`)) return;
                        try {
                          await api.deletePipeline(p.id);
                          load();
                        } catch (err) {
                          setError(err.message);
                        }
                      }}
                    >
                      Hapus
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {!loading && !pipelines.length && <div className="empty">Belum ada pipeline. Buat yang pertama.</div>}
        </div>
      </main>
    </div>
  );
}
