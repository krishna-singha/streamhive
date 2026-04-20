import type { ConnectedSessionInfo } from "../../types/streamhive";

export function FixturesTab({ session }: { session: ConnectedSessionInfo }) {
  return (
    <div className="empty-state">
      <div style={{ fontSize: 15, fontWeight: 600, color: "var(--text)" }}>
        NDJSON Fixture Capture & Replay
      </div>
      <div style={{ maxWidth: 460 }}>
        Fixture engine (`crates/fixtures`) will be wired in Phase 3 for deterministic
        NDJSON v2 capture, SHA-256 manifest verification, and throttled replay to{" "}
        <span className="mono">{session.metadata.display_name}</span>.
      </div>
    </div>
  );
}
