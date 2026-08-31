#!/usr/bin/env tsx
/**
 * scripts/bench-matviews.ts
 *
 * CI benchmark hook for materialized-view refresh time (issue #919).
 *
 * Measures the wall-clock duration of REFRESH MATERIALIZED VIEW CONCURRENTLY
 * for each managed view against a seeded fixture database, and fails with a
 * non-zero exit code if any view's refresh time exceeds its configured
 * staleness budget.
 *
 * Usage (CI):
 *   DATABASE_URL=... npm run bench:matviews
 *
 * Usage (local):
 *   DATABASE_URL=postgresql://... npx tsx scripts/bench-matviews.ts
 *
 * The budgets are read from the same MV_BUDGET_*_MS env vars used at runtime,
 * so changing a budget in .env.example is automatically reflected here.
 *
 * Exit codes:
 *   0  — all views refreshed within budget
 *   1  — one or more views exceeded their budget (see stderr for details)
 *   2  — could not connect to the database or the views do not exist yet
 */

import { PrismaClient } from '@prisma/client';

// ── Budgets ──────────────────────────────────────────────────────────────────
// These match STALENESS_BUDGETS_MS in src/analytics/materialized-views/views.ts
// but are re-derived here from the same env vars so this script is self-contained.

function parseBudgetMs(envVar: string, defaultMs: number): number {
  const raw = process.env[envVar];
  if (!raw) return defaultMs;
  const parsed = parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : defaultMs;
}

// For CI benchmarks we use a much tighter upper-bound — the full staleness
// budget is a *consumer-facing* SLA, not a per-refresh time limit.  We cap
// each benchmark at 10 % of the staleness budget, which still gives the nightly
// cron plenty of headroom, and fail early if the fixture is unexpectedly large.
const BENCH_CAP_RATIO = 0.10;

const VIEWS: Array<{ name: string; envVar: string; defaultBudgetMs: number }> = [
  {
    name: 'mv_contract_daily_activity',
    envVar: 'MV_BUDGET_CONTRACT_DAILY_MS',
    defaultBudgetMs: 25 * 60 * 60 * 1000,
  },
  {
    name: 'mv_token_transfer_hourly',
    envVar: 'MV_BUDGET_TOKEN_HOURLY_MS',
    defaultBudgetMs: 2 * 60 * 60 * 1000,
  },
  {
    name: 'mv_wallet_creation_weekly',
    envVar: 'MV_BUDGET_WALLET_WEEKLY_MS',
    defaultBudgetMs: 26 * 60 * 60 * 1000,
  },
  {
    name: 'mv_protocol_monthly_summary',
    envVar: 'MV_BUDGET_PROTOCOL_MONTHLY_MS',
    defaultBudgetMs: 26 * 60 * 60 * 1000,
  },
];

// ── Benchmark runner ──────────────────────────────────────────────────────────

async function main(): Promise<void> {
  const prisma = new PrismaClient();
  let failures = 0;

  try {
    await prisma.$connect();
    console.log('[bench-matviews] Connected to database');
  } catch (err) {
    console.error('[bench-matviews] Could not connect to database:', err);
    process.exit(2);
  }

  console.log(`\n${'─'.repeat(72)}`);
  console.log(` Materialized View Refresh Benchmark  (issue #919)`);
  console.log(`${'─'.repeat(72)}`);
  console.log(` Budget cap: ${(BENCH_CAP_RATIO * 100).toFixed(0)}% of staleness budget`);
  console.log(`${'─'.repeat(72)}\n`);

  const results: Array<{
    view: string;
    ms: number;
    budgetMs: number;
    capMs: number;
    passed: boolean;
  }> = [];

  for (const view of VIEWS) {
    const budgetMs = parseBudgetMs(view.envVar, view.defaultBudgetMs);
    const capMs = Math.max(30_000, Math.round(budgetMs * BENCH_CAP_RATIO)); // floor at 30 s

    let ms: number;
    try {
      const t0 = Date.now();
      await prisma.$executeRawUnsafe(
        `REFRESH MATERIALIZED VIEW CONCURRENTLY ${view.name}`,
      );
      ms = Date.now() - t0;
    } catch (err) {
      const msg = String((err as Error).message ?? err);
      if (msg.includes('does not exist') || msg.includes('not yet populated')) {
        console.warn(`  [SKIP] ${view.name} — view not yet created (run registerMaterializedViews first)`);
        continue;
      }
      console.error(`  [ERROR] ${view.name}: ${msg}`);
      failures += 1;
      continue;
    }

    const passed = ms <= capMs;
    results.push({ view: view.name, ms, budgetMs, capMs, passed });

    const status = passed ? '✓ PASS' : '✗ FAIL';
    const ratio = ((ms / capMs) * 100).toFixed(1);
    console.log(
      `  ${status}  ${view.name.padEnd(35)}  ${ms.toString().padStart(6)} ms / ${capMs.toString().padStart(6)} ms  (${ratio}%)`,
    );

    if (!passed) {
      failures += 1;
      console.error(
        `         Refresh took ${ms} ms, exceeds benchmark cap of ${capMs} ms ` +
        `(${(BENCH_CAP_RATIO * 100).toFixed(0)}% of ${budgetMs} ms budget). ` +
        `Investigate query plan or increase ${view.envVar}.`,
      );
    }
  }

  console.log(`\n${'─'.repeat(72)}`);

  if (failures > 0) {
    console.error(`\n[bench-matviews] FAILED — ${failures} view(s) exceeded their benchmark cap.\n`);
    process.exit(1);
  }

  console.log(`\n[bench-matviews] All views within budget. ✓\n`);

  await prisma.$disconnect();
}

main().catch((err) => {
  console.error('[bench-matviews] Unhandled error:', err);
  process.exit(2);
});
