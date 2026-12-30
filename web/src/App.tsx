import { useEffect, useState } from "react";
import { api } from "./api";
import { Application } from "./Application";
import { Check } from "./Check";
import { Evidence } from "./Evidence";
import { Migration } from "./Migration";

type Page = "migrate" | "app" | "check" | "evidence";

export function App() {
  const [page, setPage] = useState<Page>(
    location.hash === "#evidence" ? "evidence" : location.hash === "#check" ? "check" : location.hash === "#app" ? "app" : "migrate");
  const [ready, setReady] = useState(false);
  const [down, setDown] = useState(false);

  useEffect(() => {
    let stop = false;
    const poll = async () => {
      try { const h = await api.health(); setDown(false); if (h.ready) { setReady(true); return; } }
      catch { setDown(true); }
      if (!stop) setTimeout(poll, 1500);
    };
    poll();
    return () => { stop = true; };
  }, []);

  const go = (p: Page) => { setPage(p); history.replaceState(null, "", p === "migrate" ? "#" : `#${p}`); };

  return (
    <>
      <header className="top">
        <div className="brand">
          <svg width="18" height="18" viewBox="0 0 16 16" aria-hidden="true"><rect x="1" y="1" width="9" height="9" fill="#141414" /><rect x="6" y="6" width="9" height="9" fill="none" stroke="#C8401E" strokeWidth="2" /></svg>
          <b>MigraProof</b>
          <span className="muted">Migrate the warehouse. Prove nothing changed.</span>
        </div>
        <nav>
          <button className={page === "migrate" ? "on" : ""} onClick={() => go("migrate")}>Live migration</button>
          <button className={page === "app" ? "on" : ""} onClick={() => go("app")}>Application before / after</button>
          <button className={page === "check" ? "on" : ""} onClick={() => go("check")}>Check a query</button>
          <button className={page === "evidence" ? "on" : ""} onClick={() => go("evidence")}>Evidence</button>
        </nav>
        <div className={`status ${ready ? "ok" : down ? "down" : ""}`}>
          <i />{ready ? "PostgreSQL 16 · Spark 4.3 ready" : down ? "API not running: start server.py" : "Starting engines…"}
        </div>
      </header>
      <main>{page === "migrate" ? <Migration ready={ready} /> : page === "app" ? <Application ready={ready} /> : page === "check" ? <Check ready={ready} /> : <Evidence />}</main>
    </>
  );
}
