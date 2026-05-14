import React from "react";

import {
  apiFetch,
  postJson,
  type BalanceResponse,
  type HistoryOrderRow,
  type PositionRow,
  type RealizedPnlResponse,
  type TradeRow,
} from "../api";
import { usePollingTask } from "./usePollingTask";
import { usePortfolioReturnAnalytics } from "./usePortfolioReturnAnalytics";

export function usePortfolioData({
  token,
  enabled,
  page,
  selectedSymbol,
  sandbox,
}: {
  token: string;
  enabled: boolean;
  page: string;
  selectedSymbol: string;
  sandbox: boolean;
}) {
  const [balance, setBalance] = React.useState<BalanceResponse | null>(null);
  const [positions, setPositions] = React.useState<PositionRow[]>([]);
  const [historyOrders, setHistoryOrders] = React.useState<HistoryOrderRow[]>([]);
  const [localTrades, setLocalTrades] = React.useState<TradeRow[]>([]);
  const [realizedPnl, setRealizedPnl] = React.useState<RealizedPnlResponse | null>(null);
  const [error, setError] = React.useState<string>("");
  const [loading, setLoading] = React.useState(true);
  const returnAnalyticsRuntime = usePortfolioReturnAnalytics({
    token,
    enabled: enabled && page === "portfolio",
    limit: 200,
    sandbox,
  });

  const refreshPortfolio = React.useCallback(async () => {
    setLoading(true);
    try {
      const [balancePayload, positionsPayload, pnlPayload] = await Promise.all([
        postJson<BalanceResponse>("/api/okx/balance", { sandbox }, { token }),
        postJson<PositionRow[]>("/api/okx/positions", { sandbox }, { token }),
        postJson<RealizedPnlResponse>("/api/okx/realized-pnl", { sandbox }, { token }),
      ]);
      setBalance(balancePayload);
      setPositions(positionsPayload);
      setRealizedPnl(pnlPayload);
      setError("");
    } catch (err: any) {
      const errMsg = err?.message || "获取投资组合数据失败";
      setError(errMsg);
      console.error("Failed to fetch portfolio data:", err);
    } finally {
      setLoading(false);
    }
  }, [sandbox, token]);

  const refreshHistory = React.useCallback(async () => {
    try {
      const [historyPayload, tradesPayload] = await Promise.all([
        postJson<HistoryOrderRow[]>("/api/okx/history", { symbol: selectedSymbol, sandbox }, { token }),
        apiFetch<TradeRow[]>("/api/trades?limit=200", { token }),
      ]);
      setHistoryOrders(historyPayload);
      setLocalTrades(tradesPayload);
    } catch (err: any) {
      console.error("Failed to fetch history data:", err);
    }
  }, [sandbox, selectedSymbol, token]);

  const isPortfolioPage = page === "dashboard" || page === "portfolio";
  
  usePollingTask(
    React.useCallback(async () => {
      if (!isPortfolioPage) return;
      await refreshPortfolio();
    }, [refreshPortfolio, isPortfolioPage]),
    enabled && isPortfolioPage,
    [page, sandbox],
    20_000,
    60_000
  );

  usePollingTask(
    React.useCallback(async () => {
      await refreshHistory();
    }, [refreshHistory]),
    enabled && page === "history",
    [page, selectedSymbol, sandbox],
    20_000,
    60_000
  );

  return {
    balance,
    positions,
    historyOrders,
    localTrades,
    realizedPnl,
    error,
    loading,
    ...returnAnalyticsRuntime,
    refreshPortfolio,
    refreshHistory,
  };
}
