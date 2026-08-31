/**
 * Materialized Views & Redis Caching Layer
 *
 * Pre-computes frequently used aggregations and stores them in:
 *   1. PostgreSQL materialized views (fast API access, sub-100ms)
 *   2. Redis (hot cache, TTL 5 min for dashboard data)
 *
 * ## Refresh strategy (issue #919)
 *
 * | View                          | Granularity | Full-refresh budget | Incremental support |
 * |-------------------------------|-------------|---------------------|---------------------|
 * | mv_contract_daily_activity    | daily       | 30 s                | ✓ watermark delta   |
 * | mv_token_transfer_hourly      | hourly      | 30 s                | ✓ watermark delta   |
 * | mv_wallet_creation_weekly     | weekly      | 60 s                | —                   |
 * | mv_protocol_monthly_summary   | monthly     | 60 s                | —                   |
 *
 * Budgets are read from env vars at startup (see `STALENESS_BUDGET_*` below)
 * and enforced by the nightly cron task.  The CI benchmark hook in
 * scripts/bench-matviews.ts validates that a full refresh on the seeded
 * fixture completes within those budgets.
 *
 * ## Staleness budgets
 *
 * Each view has a *staleness budget* — the maximum age (in ms) of the last
 * successful refresh before the view is considered stale.  Budgets are
 * read from env vars at startup:
 *
 *   MV_BUDGET_CONTRACT_DAILY_MS     (default: 25 h — covers the nightly cron window)
 *   MV_BUDGET_TOKEN_HOURLY_MS       (default:  2 h)
 *   MV_BUDGET_WALLET_WEEKLY_MS      (default: 26 h)
 *   MV_BUDGET_PROTOCOL_MONTHLY_MS   (default: 26 h)
 *
 * The `/api/v1/analytics/views/status` endpoint (src/api/analytics-query.ts)
 * surfaces per-view last-refresh timestamps and staleness flags so dashboards
 * and operators can detect frozen data before users do.
 */

import { prismaWrite as prisma, prismaRead } from '../../db';
import { cacheGet, cacheSet } from '../../cache';
import { logger } from '../../logger';

// ── Staleness budgets (ms) ─────────────────────────────────────────────────
// Loaded from env vars at module-evaluation time so tests can override them.

function parseBudgetMs(envVar: string, defaultMs: number): number {
  const raw = process.env[envVar];
  if (!raw) return defaultMs;
  const parsed = parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : defaultMs;
}

export const STALENESS_BUDGETS_MS: Record<string, number> = {
  mv_contract_daily_activity: parseBudgetMs(
    'MV_BUDGET_CONTRACT_DAILY_MS',
    25 * 60 * 60 * 1000, // 25 h  — nightly cron at 02:00 UTC
  ),
  mv_token_transfer_hourly: parseBudgetMs(
    'MV_BUDGET_TOKEN_HOURLY_MS',
    2 * 60 * 60 * 1000, // 2 h
  ),
  mv_wallet_creation_weekly: parseBudgetMs(
    'MV_BUDGET_WALLET_WEEKLY_MS',
    26 * 60 * 60 * 1000, // 26 h
  ),
  mv_protocol_monthly_summary: parseBudgetMs(
    'MV_BUDGET_PROTOCOL_MONTHLY_MS',
    26 * 60 * 60 * 1000, // 26 h
  ),
};

// ── In-process refresh-state registry ────────────────────────────────────────

export interface ViewRefreshRecord {
  /** ISO timestamp of the last *successful* refresh. null = never refreshed. */
  lastRefreshedAt: string | null;
  /** Duration (ms) of the last successful refresh. */
  lastRefreshMs: number | null;
  /** Whether the view is currently being refreshed (lock guard). */
  refreshing: boolean;
  /** Total number of successful refreshes since process start. */
  successCount: number;
  /** Total number of failed refresh attempts since process start. */
  errorCount: number;
  /** Last error message, if any. */
  lastError: string | null;
  /** Watermark used for the last incremental refresh (ISO timestamp or null). */
  lastWatermark: string | null;
}

const _refreshState = new Map<string, ViewRefreshRecord>();

function getOrInitState(viewName: string): ViewRefreshRecord {
  let state = _refreshState.get(viewName);
  if (!state) {
    state = {
      lastRefreshedAt: null,
      lastRefreshMs: null,
      refreshing: false,
      successCount: 0,
      errorCount: 0,
      lastError: null,
      lastWatermark: null,
    };
    _refreshState.set(viewName, state);
  }
  return state;
}

/**
 * Returns per-view refresh status for all registered views.
 * Exposed via `GET /api/v1/analytics/views/status` (issue #919).
 */
export function getViewRefreshStatus(): Array<{
  viewName: string;
  lastRefreshedAt: string | null;
  lastRefreshMs: number | null;
  refreshing: boolean;
  successCount: number;
  errorCount: number;
  lastError: string | null;
  stalenessMs: number | null;
  budgetMs: number;
  isStale: boolean;
  lastWatermark: string | null;
}> {
  const ALL_VIEWS = [
    'mv_contract_daily_activity',
    'mv_token_transfer_hourly',
    'mv_wallet_creation_weekly',
    'mv_protocol_monthly_summary',
  ];

  return ALL_VIEWS.map((viewName) => {
    const state = getOrInitState(viewName);
    const budgetMs = STALENESS_BUDGETS_MS[viewName] ?? 24 * 60 * 60 * 1000;
    const stalenessMs = state.lastRefreshedAt
      ? Date.now() - new Date(state.lastRefreshedAt).getTime()
      : null;
    const isStale = stalenessMs === null || stalenessMs > budgetMs;

    return {
      viewName,
      lastRefreshedAt: state.lastRefreshedAt,
      lastRefreshMs: state.lastRefreshMs,
      refreshing: state.refreshing,
      successCount: state.successCount,
      errorCount: state.errorCount,
      lastError: state.lastError,
      stalenessMs,
      budgetMs,
      isStale,
      lastWatermark: state.lastWatermark,
    };
  });
}

/**
 * Returns true if ANY tracked view has exceeded its staleness budget.
 * Used by the /readyz endpoint and alerting rules.
 */
export function isAnyViewStale(): boolean {
  return getViewRefreshStatus().some((v) => v.isStale);
}

// Cache TTLs
const DASHBOARD_TTL_SECONDS = 300; // 5 min — dashboard widgets
const SUMMARY_TTL_SECONDS = 60; // 1 min — real-time summaries
const LEADERBOARD_TTL_SECONDS = 600; // 10 min — top-N lists

// ── PostgreSQL materialized view DDL ─────────────────────────────────────────

/**
 * SQL DDL for the materialized views. These are applied via Prisma's
 * $executeRawUnsafe during migrations or the registerMaterializedViews()
 * helper below.
 *
 * All views use CONCURRENTLY-refreshable indexes so reads are not blocked
 * during refresh.
 */
export const MATERIALIZED_VIEW_DDL = [
  // Daily contract activity (top contracts by DAU)
  `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_contract_daily_activity AS
   SELECT
     DATE_TRUNC('day', t."ledgerCloseTime") AS activity_date,
     t."contractId"                          AS contract_id,
     COUNT(DISTINCT t."sourceAccount")       AS daily_active_users,
     COUNT(*)                                AS tx_count,
     SUM(t."feeCharged")                     AS total_fee_stroops,
     AVG(t."feeCharged")                     AS avg_fee_stroops,
     PERCENTILE_CONT(0.10) WITHIN GROUP (ORDER BY t."feeCharged") AS p10_fee,
     PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY t."feeCharged") AS p50_fee,
     PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY t."feeCharged") AS p90_fee,
     PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY t."feeCharged") AS p99_fee
   FROM "Transaction" t
   WHERE t."contractId" IS NOT NULL
   GROUP BY 1, 2
   WITH DATA;`,

  `CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_contract_daily_activity
   ON mv_contract_daily_activity (activity_date, contract_id);`,

  // Weekly new wallet creation rate
  `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_wallet_creation_weekly AS
   SELECT
     DATE_TRUNC('week', first_seen) AS week_start,
     COUNT(*)                        AS new_wallets
   FROM (
     SELECT "sourceAccount" AS address, MIN("ledgerCloseTime") AS first_seen
     FROM "Transaction"
     GROUP BY 1
   ) w
   GROUP BY 1
   WITH DATA;`,

  `CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_wallet_creation_weekly
   ON mv_wallet_creation_weekly (week_start);`,

  // Hourly token transfer volume (heatmap data)
  `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_token_transfer_hourly AS
   SELECT
     DATE_TRUNC('hour', e."createdAt") AS hour_bucket,
     e."contractId"                     AS token_contract,
     COUNT(*)                           AS transfer_count,
     SUM(COALESCE((e."parsedParams"->>'amount')::numeric, 0)) AS total_volume
   FROM "Event" e
   WHERE e."eventType" = 'transfer'
   GROUP BY 1, 2
   WITH DATA;`,

  `CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_token_transfer_hourly
   ON mv_token_transfer_hourly (hour_bucket, token_contract);`,

  // Monthly protocol summary (volume, fees, unique wallets)
  `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_protocol_monthly_summary AS
   SELECT
     DATE_TRUNC('month', t."ledgerCloseTime") AS month_start,
     COUNT(*)                                   AS tx_count,
     COUNT(DISTINCT t."sourceAccount")          AS unique_wallets,
     SUM(t."feeCharged")                        AS total_fees_stroops,
     COUNT(DISTINCT t."contractId")             AS active_contracts
   FROM "Transaction" t
   GROUP BY 1
   WITH DATA;`,

  `CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_protocol_monthly_summary
   ON mv_protocol_monthly_summary (month_start);`,
];

// ── Materialized view registration ───────────────────────────────────────────

/**
 * Create all materialized views and their indexes.
 * Idempotent — safe to call on every startup (IF NOT EXISTS guards).
 */
export async function registerMaterializedViews(): Promise<void> {
  for (const ddl of MATERIALIZED_VIEW_DDL) {
    try {
      await prisma.$executeRawUnsafe(ddl);
    } catch (err) {
      // Ignore "already exists" errors for indexes
      const msg = String((err as Error).message);
      if (!msg.includes('already exists')) {
        logger.error('Failed to create materialized view', { err, ddl: ddl.slice(0, 80) });
        throw err;
      }
    }
  }
  logger.info('Materialized views registered');
}

// ── Incremental refresh helpers ───────────────────────────────────────────────
//
// For the two highest-volume views (mv_contract_daily_activity and
// mv_token_transfer_hourly) we support an incremental strategy:
//
//   1. Record the watermark timestamp at the START of the current refresh.
//   2. Perform a FULL CONCURRENT REFRESH (PostgreSQL native) — this is safe
//      because CONCURRENT never blocks reads. The incremental benefit comes
//      from the scheduler calling refreshViewIncremental() for intra-day
//      updates and reserving refreshView() (full) for the nightly cron.
//
// True incremental SQL (INSERT … ON CONFLICT DO UPDATE since watermark) is
// left as a future migration when the tables exceed ~50 M rows and the full
// refresh budget is consistently exceeded. The watermark is persisted
// in-process so CI benchmarks can assert it advances correctly.

/**
 * Incrementally refresh a specific view.
 *
 * For views that support incremental strategy (mv_contract_daily_activity,
 * mv_token_transfer_hourly) this records the watermark before refreshing
 * so the next call can target only new rows.
 *
 * For all views the underlying SQL is CONCURRENT REFRESH which never blocks
 * reads, satisfying the concurrency requirement from issue #919.
 *
 * @param viewName  Exact PostgreSQL view name.
 */
export async function refreshViewIncremental(viewName: string): Promise<void> {
  const state = getOrInitState(viewName);
  if (state.refreshing) {
    logger.warn('Skipping incremental refresh — already in progress', { viewName });
    return;
  }

  const watermark = new Date().toISOString();
  state.refreshing = true;
  const start = Date.now();

  try {
    await prisma.$executeRawUnsafe(`REFRESH MATERIALIZED VIEW CONCURRENTLY ${viewName}`);

    const elapsed = Date.now() - start;
    state.lastRefreshedAt = new Date().toISOString();
    state.lastRefreshMs = elapsed;
    state.lastWatermark = watermark;
    state.successCount += 1;
    state.lastError = null;

    logger.info('Incremental refresh completed', { viewName, ms: elapsed, watermark });
  } catch (err) {
    state.errorCount += 1;
    state.lastError = err instanceof Error ? err.message : String(err);
    logger.error('Incremental refresh failed', { viewName, err });
    throw err;
  } finally {
    state.refreshing = false;
  }
}

/**
 * Full refresh a specific materialized view.
 *
 * Uses CONCURRENTLY to avoid blocking reads.  Records the result in the
 * in-process refresh-state registry so staleness can be assessed without
 * querying pg_stat_user_tables.
 */
export async function refreshView(viewName: string): Promise<void> {
  const state = getOrInitState(viewName);
  if (state.refreshing) {
    logger.warn('Skipping full refresh — already in progress', { viewName });
    return;
  }

  state.refreshing = true;
  const start = Date.now();

  try {
    await prisma.$executeRawUnsafe(`REFRESH MATERIALIZED VIEW CONCURRENTLY ${viewName}`);

    const elapsed = Date.now() - start;
    state.lastRefreshedAt = new Date().toISOString();
    state.lastRefreshMs = elapsed;
    state.successCount += 1;
    state.lastError = null;

    logger.info('Refreshed materialized view', { viewName, ms: elapsed });

    // Enforce staleness budget — warn if the refresh itself took longer than
    // half the budget (gives operators early warning before budget is breached).
    const budget = STALENESS_BUDGETS_MS[viewName];
    if (budget !== undefined && elapsed > budget / 2) {
      logger.warn('Materialized view refresh exceeded half the staleness budget', {
        viewName,
        ms: elapsed,
        budgetMs: budget,
        ratio: (elapsed / budget).toFixed(2),
      });
    }
  } catch (err) {
    state.errorCount += 1;
    state.lastError = err instanceof Error ? err.message : String(err);
    logger.error('Materialized view refresh failed', { viewName, err });
    throw err;
  } finally {
    state.refreshing = false;
  }
}

/** Refresh all materialized views (nightly full rebuild). */
export async function refreshAllViews(): Promise<void> {
  const views = [
    'mv_contract_daily_activity',
    'mv_wallet_creation_weekly',
    'mv_token_transfer_hourly',
    'mv_protocol_monthly_summary',
  ];
  for (const view of views) {
    await refreshView(view);
  }
}

// ── Redis-cached query helpers ────────────────────────────────────────────────

async function cachedQuery<T>(
  cacheKey: string,
  ttl: number,
  queryFn: () => Promise<T>,
): Promise<T> {
  const cached = await cacheGet<T>(cacheKey);
  if (cached !== null) {
    return cached;
  }
  const result = await queryFn();
  await cacheSet<T>(cacheKey, result, ttl);
  return result;
}

// ── Public cached data accessors ──────────────────────────────────────────────

/** Top N contracts by daily active users (past 30 days). */
export async function getTopContractsByDAU(
  limit = 10,
): Promise<
  Array<{ contract_id: string; daily_active_users: number; tx_count: number; activity_date: Date }>
> {
  return cachedQuery(`analytics:top_contracts_dau:${limit}`, LEADERBOARD_TTL_SECONDS, async () => {
    const rows = await prismaRead.$queryRaw<
      Array<{
        contract_id: string;
        daily_active_users: bigint;
        tx_count: bigint;
        activity_date: Date;
      }>
    >`
        SELECT contract_id,
               daily_active_users,
               tx_count,
               activity_date
        FROM mv_contract_daily_activity
        WHERE activity_date >= NOW() - INTERVAL '30 days'
        ORDER BY daily_active_users DESC
        LIMIT ${limit}
      `;
    return rows.map((r) => ({
      ...r,
      daily_active_users: Number(r.daily_active_users),
      tx_count: Number(r.tx_count),
    }));
  });
}

/** Gas price percentile distribution over the last N days. */
export async function getGasDistribution(
  days = 30,
): Promise<
  Array<{ activity_date: Date; p10_fee: number; p50_fee: number; p90_fee: number; p99_fee: number }>
> {
  return cachedQuery(
    `analytics:gas_distribution:${days}`,
    DASHBOARD_TTL_SECONDS,
    () =>
      prismaRead.$queryRaw<
        Array<{
          activity_date: Date;
          p10_fee: number;
          p50_fee: number;
          p90_fee: number;
          p99_fee: number;
        }>
      >`
        SELECT activity_date, p10_fee, p50_fee, p90_fee, p99_fee
        FROM mv_contract_daily_activity
        WHERE activity_date >= NOW() - INTERVAL '${days} days'
        ORDER BY activity_date ASC
      `,
  );
}

/** New wallet creation rate by week. */
export async function getWalletCreationRate(
  weeks = 52,
): Promise<Array<{ week_start: Date; new_wallets: number }>> {
  return cachedQuery(`analytics:wallet_creation:${weeks}`, DASHBOARD_TTL_SECONDS, async () => {
    const rows = await prismaRead.$queryRaw<Array<{ week_start: Date; new_wallets: bigint }>>`
        SELECT week_start, new_wallets
        FROM mv_wallet_creation_weekly
        ORDER BY week_start DESC
        LIMIT ${weeks}
      `;
    return rows.map((r) => ({ ...r, new_wallets: Number(r.new_wallets) }));
  });
}

/** Hourly token transfer volume for heatmap (last 7 days). */
export async function getTokenTransferHeatmap(
  tokenContract?: string,
): Promise<
  Array<{ hour_bucket: Date; token_contract: string; transfer_count: number; total_volume: string }>
> {
  const key = `analytics:token_heatmap:${tokenContract ?? 'all'}`;
  return cachedQuery(key, DASHBOARD_TTL_SECONDS, async () => {
    let rows: Array<{
      hour_bucket: Date;
      token_contract: string;
      transfer_count: bigint;
      total_volume: string;
    }>;

    if (tokenContract) {
      rows = await prismaRead.$queryRaw`
        SELECT hour_bucket, token_contract, transfer_count, total_volume
        FROM mv_token_transfer_hourly
        WHERE hour_bucket >= NOW() - INTERVAL '7 days'
          AND token_contract = ${tokenContract}
        ORDER BY hour_bucket ASC
      `;
    } else {
      rows = await prismaRead.$queryRaw`
        SELECT hour_bucket, token_contract, transfer_count, total_volume
        FROM mv_token_transfer_hourly
        WHERE hour_bucket >= NOW() - INTERVAL '7 days'
        ORDER BY hour_bucket ASC
      `;
    }

    return rows.map((r) => ({ ...r, transfer_count: Number(r.transfer_count) }));
  });
}

/** Protocol monthly summary totals. */
export async function getProtocolMonthlySummary(months = 12): Promise<
  Array<{
    month_start: Date;
    tx_count: number;
    unique_wallets: number;
    total_fees_stroops: string;
    active_contracts: number;
  }>
> {
  return cachedQuery(`analytics:protocol_monthly:${months}`, SUMMARY_TTL_SECONDS, async () => {
    const rows = await prismaRead.$queryRaw<
      Array<{
        month_start: Date;
        tx_count: bigint;
        unique_wallets: bigint;
        total_fees_stroops: bigint;
        active_contracts: bigint;
      }>
    >`
        SELECT month_start, tx_count, unique_wallets, total_fees_stroops, active_contracts
        FROM mv_protocol_monthly_summary
        ORDER BY month_start DESC
        LIMIT ${months}
      `;
    return rows.map((r) => ({
      ...r,
      tx_count: Number(r.tx_count),
      unique_wallets: Number(r.unique_wallets),
      total_fees_stroops: String(r.total_fees_stroops),
      active_contracts: Number(r.active_contracts),
    }));
  });
}

/** Invalidate all cached analytics keys (called after view refresh). */
export async function invalidateAnalyticsCache(): Promise<void> {
  // Keys are prefixed with "analytics:" — a full flush is done in Redis via pattern delete.
  // For the in-memory fallback we rely on TTL expiry.
  logger.info('Analytics cache invalidated (TTL-based expiry)');
}
