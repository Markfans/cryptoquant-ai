import React from "react";

import {
  apiFetch,
  type OrderLifecycleEvent,
  type RiskState,
  type SecurityEvent,
} from "../api";
import { usePollingTask } from "./usePollingTask";

export function useReliabilityData({
  token,
  enabled,
  page,
}: {
  token: string;
  enabled: boolean;
  page: string;
}) {
  const [riskState, setRiskState] = React.useState<RiskState | null>(null);
  const [orderLifecycle, setOrderLifecycle] = React.useState<OrderLifecycleEvent[]>([]);
  const [securityEvents, setSecurityEvents] = React.useState<SecurityEvent[]>([]);
  const [error, setError] = React.useState<string>("");
  const [loading, setLoading] = React.useState(true);

  const refreshRiskState = React.useCallback(async () => {
    try {
      const state = await apiFetch<RiskState>("/api/risk/state", { token });
      setRiskState(state);
      setError("");
    } catch (err: any) {
      setError(err?.message || "获取风险状态失败");
      console.error("Failed to fetch risk state:", err);
    }
  }, [token]);

  const refreshReliability = React.useCallback(async () => {
    setLoading(true);
    try {
      const [riskPayload, lifecyclePayload, securityPayload] = await Promise.all([
        apiFetch<RiskState>("/api/risk/state", { token }),
        apiFetch<OrderLifecycleEvent[]>("/api/orders/lifecycle", { token }),
        apiFetch<SecurityEvent[]>("/api/security/events", { token }),
      ]);
      setRiskState(riskPayload);
      setOrderLifecycle(lifecyclePayload);
      setSecurityEvents(securityPayload);
      setError("");
    } catch (err: any) {
      setError(err?.message || "获取可靠性数据失败");
      console.error("Failed to fetch reliability data:", err);
    } finally {
      setLoading(false);
    }
  }, [token]);

  usePollingTask(
    React.useCallback(async () => {
      await refreshReliability();
    }, [refreshReliability]),
    enabled && (page === "reliability" || page === "dashboard"),
    [page],
    20_000,
    60_000
  );

  return { riskState, setRiskState, orderLifecycle, securityEvents, error, loading, refreshRiskState, refreshReliability };
}
