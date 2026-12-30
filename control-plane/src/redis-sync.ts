import type { Redis } from "ioredis";
import type { Pool } from "pg";
import { query } from "./db";

export type LimitRow = {
  merchant_id: string;
  name: string;
  webhook_url: string;
  webhook_secret: string;
  enabled: boolean;
  algorithm: string;
  limit_count: number;
  window_seconds: number;
  burst: number;
  refill_rate: number;
  spend_limit_cents: string | number;
  spend_window_seconds: number;
  velocity_limit: number;
  velocity_window_seconds: number;
  fraud_flag_zscore: number;
  fraud_block_zscore: number;
  fraud_card_flag: number;
  fraud_card_block: number;
  fraud_velocity_flag: number;
  fraud_velocity_block: number;
};

export type KeyRow = {
  id: string;
  merchant_id: string;
  key_hash: string;
  status: string;
};

const apiKeyKey = (hash: string) => `pay:apikey:${hash}`;
const policyKey = (merchantId: string) => `pay:merchant:${merchantId}:policy`;

export async function publishUpdate(
  redis: Redis,
  channel: string,
  payload: { type: string; merchant_id?: string },
): Promise<void> {
  await redis.publish(channel, JSON.stringify(payload));
}

export async function writeKey(redis: Redis, key: KeyRow): Promise<void> {
  if (key.status !== "active") {
    await redis.del(apiKeyKey(key.key_hash));
    return;
  }
  await redis.set(
    apiKeyKey(key.key_hash),
    JSON.stringify({
      merchant_id: key.merchant_id,
      key_id: key.id,
      status: key.status,
    }),
  );
}

export function policyPayload(row: LimitRow, paymentsUrl: string) {
  return {
    merchant_id: row.merchant_id,
    name: row.name,
    algorithm: row.algorithm,
    limit: row.limit_count,
    window_seconds: row.window_seconds,
    burst: row.burst,
    refill_rate: Number(row.refill_rate),
    spend_limit_cents: Number(row.spend_limit_cents),
    spend_window_seconds: row.spend_window_seconds,
    velocity_limit: row.velocity_limit,
    velocity_window_seconds: row.velocity_window_seconds,
    fraud_flag_zscore: Number(row.fraud_flag_zscore),
    fraud_block_zscore: Number(row.fraud_block_zscore),
    fraud_card_flag: row.fraud_card_flag,
    fraud_card_block: row.fraud_card_block,
    fraud_velocity_flag: row.fraud_velocity_flag,
    fraud_velocity_block: row.fraud_velocity_block,
    webhook_url: row.webhook_url,
    webhook_secret: row.webhook_secret,
    upstream_url: paymentsUrl,
    enabled: row.enabled,
  };
}

export async function writePolicy(redis: Redis, row: LimitRow, paymentsUrl: string): Promise<void> {
  await redis.set(policyKey(row.merchant_id), JSON.stringify(policyPayload(row, paymentsUrl)));
}

export async function deleteMerchantState(redis: Redis, merchantId: string, hashes: string[]): Promise<void> {
  const keys = [policyKey(merchantId), ...hashes.map(apiKeyKey)];
  if (keys.length > 0) {
    await redis.del(...keys);
  }
}

export async function hydrateRedis(pool: Pool, redis: Redis, paymentsUrl: string): Promise<void> {
  const limits = await query<LimitRow>(
    pool,
    `SELECT m.id AS merchant_id, m.name, m.webhook_url, m.webhook_secret, m.enabled,
            l.algorithm, l.limit_count, l.window_seconds, l.burst, l.refill_rate,
            l.spend_limit_cents, l.spend_window_seconds, l.velocity_limit, l.velocity_window_seconds,
            l.fraud_flag_zscore, l.fraud_block_zscore, l.fraud_card_flag, l.fraud_card_block,
            l.fraud_velocity_flag, l.fraud_velocity_block
       FROM merchants m
       JOIN merchant_limits l ON l.merchant_id = m.id`,
  );
  const keys = await query<KeyRow>(pool, `SELECT id, merchant_id, key_hash, status FROM api_keys`);

  const pipeline = redis.pipeline();
  for (const row of limits) {
    pipeline.set(policyKey(row.merchant_id), JSON.stringify(policyPayload(row, paymentsUrl)));
  }
  for (const key of keys) {
    if (key.status === "active") {
      pipeline.set(
        apiKeyKey(key.key_hash),
        JSON.stringify({ merchant_id: key.merchant_id, key_id: key.id, status: key.status }),
      );
    } else {
      pipeline.del(apiKeyKey(key.key_hash));
    }
  }
  await pipeline.exec();
}

export async function readUsage(redis: Redis, merchantId: string) {
  const [requests, allowed, limited, spend] = await redis.mget(
    `pay:metrics:${merchantId}:requests`,
    `pay:metrics:${merchantId}:allowed`,
    `pay:metrics:${merchantId}:limited`,
    `pay:metrics:${merchantId}:spend_cents`,
  );
  return {
    merchant_id: merchantId,
    requests: Number(requests ?? 0),
    allowed: Number(allowed ?? 0),
    limited: Number(limited ?? 0),
    spend_cents: Number(spend ?? 0),
  };
}
