import type { Pool } from "pg";
import type { Redis } from "ioredis";
import type { Logger } from "pino";
import { hashApiKey, generateWebhookSecret } from "./hash";
import { query } from "./db";
import { hydrateRedis } from "./redis-sync";

export async function seedDemoMerchant(
  pool: Pool,
  redis: Redis,
  opts: { demoApiKey: string; demoPaymentsUrl: string },
  log: Logger,
): Promise<void> {
  const existing = await query<{ id: string }>(pool, "SELECT id FROM merchants WHERE name = $1", ["demo"]);
  if (existing.length > 0) {
    await hydrateRedis(pool, redis, opts.demoPaymentsUrl);
    log.info("demo merchant already present, redis rehydrated");
    return;
  }

  const merchants = await query<{ id: string }>(
    pool,
    `INSERT INTO merchants (name, webhook_url, webhook_secret, enabled)
     VALUES ($1, '', $2, TRUE)
     RETURNING id`,
    ["demo", generateWebhookSecret()],
  );
  const merchantId = merchants[0].id;

  await pool.query(
    `INSERT INTO merchant_limits (
        merchant_id, algorithm, limit_count, window_seconds, burst, refill_rate,
        spend_limit_cents, spend_window_seconds, velocity_limit, velocity_window_seconds
     ) VALUES ($1, 'token_bucket', 200, 60, 50, 20, 50000000, 3600, 200, 60)`,
    [merchantId],
  );

  const hash = hashApiKey(opts.demoApiKey);
  await pool.query(
    `INSERT INTO api_keys (merchant_id, name, key_hash, key_prefix, status)
     VALUES ($1, 'demo', $2, $3, 'active')`,
    [merchantId, hash, opts.demoApiKey.slice(0, 12)],
  );

  await hydrateRedis(pool, redis, opts.demoPaymentsUrl);
  log.info({ merchantId }, "seeded demo merchant");
}
