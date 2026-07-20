"use client";

import { useEffect, useRef, useState } from "react";
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  CartesianGrid,
} from "recharts";
import { Activity, Wifi, WifiOff, Moon, Sun, Search } from "lucide-react";

const WS_URL = "ws://localhost:8080/ws";
const API_URL = "http://localhost:8080/api/v1";
const WINDOW = 60; // keep last 60 seconds of data on the chart

interface MetricsEvent {
  type: "metrics";
  tps: number;
  timestamp: number;
}

interface TransactionEvent {
  type: "transaction";
  from_account_id: string;
  to_account_id: string;
  amount: number;
  reference_id: string;
  timestamp: number;
}

interface DataPoint {
  time: string;
  tps: number;
}

function shortId(id: string): string {
  if (id.length <= 12) return id;
  return `${id.slice(0, 8)}…${id.slice(-4)}`;
}

export default function Dashboard() {
  const [darkMode, setDarkMode] = useState(true);
  const [connected, setConnected] = useState(false);
  const [history, setHistory] = useState<DataPoint[]>([]);
  const [currentTps, setCurrentTps] = useState(0);
  const [transactions, setTransactions] = useState<TransactionEvent[]>([]);
  const [searchId, setSearchId] = useState("");
  const [balanceResult, setBalanceResult] = useState<string | null>(null);
  const [balanceError, setBalanceError] = useState<string | null>(null);
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    function connect() {
      const ws = new WebSocket(WS_URL);
      wsRef.current = ws;

      ws.onopen = () => setConnected(true);
      ws.onclose = () => {
        setConnected(false);
        setTimeout(connect, 2000); // auto-reconnect after 2 seconds
      };
      ws.onerror = () => ws.close();

      ws.onmessage = (event) => {
        // Safe-guard against empty or unexpected payloads
        if (!event.data || typeof event.data !== "string") return;

        try {
          const data = JSON.parse(event.data);

          if (data.type === "metrics") {
            const m = data as MetricsEvent;
            setCurrentTps(m.tps);
            setHistory((prev) => {
              const point: DataPoint = {
                time: new Date(m.timestamp).toLocaleTimeString(),
                tps: m.tps,
              };
              return [...prev.slice(-(WINDOW - 1)), point];
            });
          }

          if (data.type === "transaction") {
            const t = data as TransactionEvent;
            setTransactions((prev) => [t, ...prev.slice(0, 19)]); // keep last 20
          }
        } catch (e) {
          // Prevents 'Unexpected end of JSON input' from crashing the application UI
          console.warn(
            "Skipping partial or malformed JSON packet during high load:",
            e,
          );
        }
      };
    }

    connect();
    return () => wsRef.current?.close();
  }, []);

  async function lookupBalance() {
    setBalanceError(null);
    setBalanceResult(null);
    if (!searchId.trim()) return;

    try {
      const res = await fetch(`${API_URL}/accounts/${searchId.trim()}/balance`);
      if (!res.ok) {
        setBalanceError("No balance found for this account ID");
        return;
      }
      const data = await res.json();
      setBalanceResult(data.balance);
    } catch {
      setBalanceError("Could not reach the gateway");
    }
  }

  const theme = darkMode
    ? {
        bg: "#0a0a0a",
        panel: "#141414",
        border: "#262626",
        text: "#e5e5e5",
        textMuted: "#737373",
        accent: "#22c55e",
        accentMuted: "#15803d",
      }
    : {
        bg: "#fafafa",
        panel: "#ffffff",
        border: "#e5e5e5",
        text: "#171717",
        textMuted: "#737373",
        accent: "#16a34a",
        accentMuted: "#15803d",
      };

  return (
    <div
      style={{
        minHeight: "100vh",
        background: theme.bg,
        color: theme.text,
        fontFamily: "'JetBrains Mono', 'Courier New', monospace",
        padding: "24px",
      }}
    >
      <div style={{ maxWidth: "1100px", margin: "0 auto" }}>
        {/* Header */}
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            marginBottom: "24px",
          }}
        >
          <div>
            <div
              style={{
                fontSize: "18px",
                fontWeight: 600,
                letterSpacing: "-0.02em",
              }}
            >
              ApexLedger
            </div>
            <div
              style={{
                fontSize: "12px",
                color: theme.textMuted,
                marginTop: "2px",
              }}
            >
              distributed ledger — live operations
            </div>
          </div>

          <div style={{ display: "flex", alignItems: "center", gap: "12px" }}>
            <div
              style={{
                display: "flex",
                alignItems: "center",
                gap: "6px",
                fontSize: "12px",
                padding: "5px 10px",
                borderRadius: "4px",
                border: `1px solid ${theme.border}`,
                color: connected ? theme.accent : "#ef4444",
              }}
            >
              {connected ? <Wifi size={13} /> : <WifiOff size={13} />}
              {connected ? "LIVE" : "RECONNECTING"}
            </div>
            <button
              onClick={() => setDarkMode(!darkMode)}
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "center",
                width: "32px",
                height: "32px",
                borderRadius: "4px",
                border: `1px solid ${theme.border}`,
                background: "transparent",
                color: theme.text,
                cursor: "pointer",
              }}
            >
              {darkMode ? <Sun size={14} /> : <Moon size={14} />}
            </button>
          </div>
        </div>

        {/* Stat row */}
        <div
          style={{
            display: "grid",
            gridTemplateColumns: "repeat(3, 1fr)",
            gap: "1px",
            background: theme.border,
            border: `1px solid ${theme.border}`,
            marginBottom: "16px",
          }}
        >
          <StatCell
            theme={theme}
            label="TRANSACTIONS/SEC"
            value={currentTps.toString()}
          />
          <StatCell
            theme={theme}
            label="ACTIVE CONNECTIONS"
            value={connected ? "1" : "0"}
          />
          <StatCell
            theme={theme}
            label="STATUS"
            value={connected ? "OPERATIONAL" : "DEGRADED"}
            valueColor={connected ? theme.accent : "#ef4444"}
          />
        </div>

        {/* Chart */}
        <div
          style={{
            border: `1px solid ${theme.border}`,
            background: theme.panel,
            padding: "16px",
            marginBottom: "16px",
          }}
        >
          <div
            style={{
              display: "flex",
              alignItems: "center",
              gap: "6px",
              fontSize: "12px",
              color: theme.textMuted,
              marginBottom: "12px",
            }}
          >
            <Activity size={13} />
            THROUGHPUT — LAST 60 SECONDS
          </div>
          <ResponsiveContainer width="100%" height={200}>
            <LineChart data={history}>
              <CartesianGrid
                strokeDasharray="2 4"
                stroke={theme.border}
                vertical={false}
              />
              <XAxis
                dataKey="time"
                tick={{ fontSize: 10, fill: theme.textMuted }}
                interval="preserveStartEnd"
                axisLine={{ stroke: theme.border }}
                tickLine={false}
              />
              <YAxis
                tick={{ fontSize: 10, fill: theme.textMuted }}
                width={30}
                axisLine={{ stroke: theme.border }}
                tickLine={false}
              />
              <Tooltip
                contentStyle={{
                  background: theme.panel,
                  border: `1px solid ${theme.border}`,
                  fontSize: 12,
                  borderRadius: 4,
                }}
                labelStyle={{ color: theme.textMuted }}
              />
              <Line
                type="monotone"
                dataKey="tps"
                stroke={theme.accent}
                strokeWidth={1.5}
                dot={false}
              />
            </LineChart>
          </ResponsiveContainer>
        </div>

        {/* Two-column: balance lookup + transaction feed */}
        <div
          style={{
            display: "grid",
            gridTemplateColumns: "320px 1fr",
            gap: "16px",
          }}
        >
          {/* Balance lookup */}
          <div
            style={{
              border: `1px solid ${theme.border}`,
              background: theme.panel,
              padding: "16px",
            }}
          >
            <div
              style={{
                fontSize: "12px",
                color: theme.textMuted,
                marginBottom: "12px",
              }}
            >
              ACCOUNT BALANCE LOOKUP
            </div>
            <div style={{ display: "flex", gap: "6px", marginBottom: "12px" }}>
              <input
                value={searchId}
                onChange={(e) => setSearchId(e.target.value)}
                onKeyDown={(e) => e.key === "Enter" && lookupBalance()}
                placeholder="account UUID"
                style={{
                  flex: 1,
                  background: "transparent",
                  border: `1px solid ${theme.border}`,
                  color: theme.text,
                  fontSize: "12px",
                  padding: "8px",
                  fontFamily: "inherit",
                  outline: "none",
                }}
              />
              <button
                onClick={lookupBalance}
                style={{
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "center",
                  width: "36px",
                  border: `1px solid ${theme.border}`,
                  background: "transparent",
                  color: theme.text,
                  cursor: "pointer",
                }}
              >
                <Search size={14} />
              </button>
            </div>
            {balanceResult !== null && (
              <div>
                <div style={{ fontSize: "11px", color: theme.textMuted }}>
                  BALANCE
                </div>
                <div
                  style={{
                    fontSize: "22px",
                    fontWeight: 600,
                    color: theme.accent,
                  }}
                >
                  {Number(balanceResult).toLocaleString("en-IN", {
                    minimumFractionDigits: 2,
                  })}
                </div>
              </div>
            )}
            {balanceError && (
              <div style={{ fontSize: "12px", color: "#ef4444" }}>
                {balanceError}
              </div>
            )}
          </div>

          {/* Live transaction feed */}
          <div
            style={{
              border: `1px solid ${theme.border}`,
              background: theme.panel,
              padding: "16px",
            }}
          >
            <div
              style={{
                fontSize: "12px",
                color: theme.textMuted,
                marginBottom: "12px",
              }}
            >
              LIVE TRANSACTION FEED
            </div>
            <div
              style={{
                display: "flex",
                flexDirection: "column",
                gap: "6px",
                maxHeight: "260px",
                overflowY: "auto",
              }}
            >
              {transactions.length === 0 && (
                <div style={{ fontSize: "12px", color: theme.textMuted }}>
                  Waiting for transactions…
                </div>
              )}
              {transactions.map((tx, i) => (
                <div
                  key={tx.reference_id + i}
                  style={{
                    display: "grid",
                    gridTemplateColumns: "1fr 1fr 90px 70px",
                    gap: "8px",
                    fontSize: "11px",
                    padding: "6px 8px",
                    background: theme.bg,
                    border: `1px solid ${theme.border}`,
                  }}
                >
                  <span style={{ color: theme.textMuted }}>
                    {shortId(tx.from_account_id)}
                  </span>
                  <span style={{ color: theme.textMuted }}>
                    {shortId(tx.to_account_id)}
                  </span>
                  <span style={{ color: theme.text, textAlign: "right" }}>
                    {tx.amount.toLocaleString("en-IN", {
                      minimumFractionDigits: 2,
                    })}
                  </span>
                  <span style={{ color: theme.textMuted, textAlign: "right" }}>
                    {new Date(tx.timestamp).toLocaleTimeString()}
                  </span>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}

function StatCell({
  theme,
  label,
  value,
  valueColor,
}: {
  theme: { panel: string; textMuted: string; text: string };
  label: string;
  value: string;
  valueColor?: string;
}) {
  return (
    <div style={{ background: theme.panel, padding: "16px" }}>
      <div
        style={{
          fontSize: "11px",
          color: theme.textMuted,
          marginBottom: "6px",
        }}
      >
        {label}
      </div>
      <div
        style={{
          fontSize: "26px",
          fontWeight: 600,
          color: valueColor || theme.text,
        }}
      >
        {value}
      </div>
    </div>
  );
}
