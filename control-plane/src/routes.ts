import { Router } from "express";
import type { Pool } from "pg";
import type { Redis } from "ioredis";
import { z } from "zod";
import { query, withTransaction } from "./db";
import { ApiError } from "./errors";
import { generateApiKey, generateWebhookSecret, hashApiKey } from "./hash";
import { pageResult, parsePageQuery } from "./pagination";
import {
  deleteMerchantState,
  publishUpdate,
  readUsage,
  writeKey,
  writePolicy,
  type KeyRow,
  type LimitRow,
} from "./redis-sync";

const uuid = z.string().uuid();

const defaultLimits = {
  algorithm: "token_bucket" as const,
  limit: 100,
  window_seconds: 60,
  burst: 20,
  refill_rate: 10,
  spend_limit_cents: 5_000_000,
  spend_window_seconds: 3600,
  velocity_limit: 60,
  velocity_window_seconds: 60,
  fraud_flag_zscore: 3,
  fraud_block_zscore: 4.5,
  fraud_card_flag: 5,
  fraud_card_block: 8,
  fraud_velocity_flag: 25,
  fraud_velocity_block: 40,
};

const limitsSchema = z.object({
  algorithm: z.enum(["token_bucket", "sliding_window"]).default("token_bucket"),
  limit: z.number().int().positive().default(100),
  window_seconds: z.number().int().positive().default(60),
  burst: z.number().int().positive().default(20),
  refill_rate: z.number().positive().default(10),
  spend_limit_cents: z.number().int().positive().default(5_000_000),
  spend_window_seconds: z.number().int().positive().default(3600),
  velocity_limit: z.number().int().positive().default(60),
  velocity_window_seconds: z.number().int().positive().default(60),
  fraud_flag_zscore: z.number().positive().default(3),
  fraud_block_zscore: z.number().positive().default(4.5),
  fraud_card_flag: z.number().int().positive().default(5),
  fraud_card_block: z.number().int().positive().default(8),
  fraud_velocity_flag: z.number().int().positive().default(25),
  fraud_velocity_block: z.number().int().positive().default(40),
});

const merchantCreate = z.object({
  name: z.string().min(1).max(80),
  webhook_url: z.string().url().optional().or(z.literal("")),
  enabled: z.boolean().optional().default(true),
  limits: limitsSchema.optional(),
});

const merchantPatch = z
  .object({
    name: z.string().min(1).max(80).optional(),
    webhook_url: z.string().url().optional().or(z.literal("")),
    enabled: z.boolean().optional(),
  })
  .refine((body) => Object.keys(body).length > 0, { message: "at least one field is required" });

const keyCreate = z.object({
  name: z.string().min(1).max(80).optional().default("default"),
});

type Deps = {
  pool: Pool;
  redis: Redis;
  channel: string;
  paymentsUrl: string;
};

type MerchantRow = {
  id: string;
  name: string;
  webhook_url: string;
  enabled: boolean;
  created_at: Date;
  updated_at: Date;
};

type ApiKeyPublic = {
  id: string;
  merchant_id: string;
  name: string;
  prefix: string;
  status: string;
  created_at: Date;
  revoked_at: Date | null;
};

export function apiRouter({ pool, redis, channel, paymentsUrl }: Deps): Router {
  const router = Router();

  router.get("/merchants", async (req, res, next) => {
    try {
      const page = parsePageQuery(req.query as Record<string, unknown>);
      const params: unknown[] = [];
      let where = "";
      if (page.cursor) {
        params.push(page.cursor.createdAt, page.cursor.id);
        where = `WHERE (m.created_at, m.id) > ($1::timestamptz, $2::uuid)`;
      }
      params.push(page.limit + 1);
      const rows = await query<MerchantRow & { cursor_ts: string }>(
        pool,
        `SELECT m.id, m.name, m.webhook_url, m.enabled, m.created_at, m.updated_at,
                m.created_at::text AS cursor_ts
           FROM merchants m
           ${where}
           ORDER BY m.created_at ASC, m.id ASC
           LIMIT $${params.length}`,
        params,
      );
      res.json(pageResult(rows, page.limit));
    } catch (err) {
      next(err);
    }
  });

  router.post("/merchants", async (req, res, next) => {
    try {
      const parsed = merchantCreate.safeParse(req.body);
      if (!parsed.success) {
        throw new ApiError(400, "invalid_request", "invalid merchant", parsed.error.flatten());
      }
      const body = parsed.data;
      const limits = { ...defaultLimits, ...(body.limits ?? {}) };
      const secret = generateWebhookSecret();

      const created = await withTransaction(pool, async (client) => {
        const merchantRes = await client.query<MerchantRow>(
          `INSERT INTO merchants (name, webhook_url, webhook_secret, enabled)
           VALUES ($1, $2, $3, $4)
           RETURNING id, name, webhook_url, enabled, created_at, updated_at`,
          [body.name, body.webhook_url ?? "", secret, body.enabled],
        );
        const merchant = merchantRes.rows[0];
        await client.query(
          `INSERT INTO merchant_limits (
              merchant_id, algorithm, limit_count, window_seconds, burst, refill_rate,
              spend_limit_cents, spend_window_seconds, velocity_limit, velocity_window_seconds,
              fraud_flag_zscore, fraud_block_zscore, fraud_card_flag, fraud_card_block,
              fraud_velocity_flag, fraud_velocity_block
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
          [
            merchant.id,
            limits.algorithm,
            limits.limit,
            limits.window_seconds,
            limits.burst,
            limits.refill_rate,
            limits.spend_limit_cents,
            limits.spend_window_seconds,
            limits.velocity_limit,
            limits.velocity_window_seconds,
            limits.fraud_flag_zscore,
            limits.fraud_block_zscore,
            limits.fraud_card_flag,
            limits.fraud_card_block,
            limits.fraud_velocity_flag,
            limits.fraud_velocity_block,
          ],
        );
        return merchant;
      });

      await syncMerchant(pool, redis, channel, created.id, paymentsUrl, "merchant.created");
      res.setHeader("Location", `/v1/merchants/${created.id}`);
      res.status(201).json({ data: { ...created, webhook_secret: secret } });
    } catch (err: unknown) {
      if (isUniqueViolation(err)) {
        next(new ApiError(409, "conflict", "merchant name already exists"));
        return;
      }
      next(err);
    }
  });

  router.get("/merchants/:merchantId", async (req, res, next) => {
    try {
      const merchant = await loadMerchant(pool, parseId(req.params.merchantId, "merchantId"));
      res.json({ data: merchant });
    } catch (err) {
      next(err);
    }
  });

  router.patch("/merchants/:merchantId", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const parsed = merchantPatch.safeParse(req.body);
      if (!parsed.success) {
        throw new ApiError(400, "invalid_request", "invalid merchant", parsed.error.flatten());
      }
      const current = await loadMerchant(pool, merchantId);
      const nextMerchant = { ...current, ...parsed.data };
      await pool.query(
        `UPDATE merchants
            SET name = $2, webhook_url = $3, enabled = $4, updated_at = now()
          WHERE id = $1`,
        [merchantId, nextMerchant.name, nextMerchant.webhook_url, nextMerchant.enabled],
      );
      await syncMerchant(pool, redis, channel, merchantId, paymentsUrl, "merchant.updated");
      const merchant = await loadMerchant(pool, merchantId);
      res.json({ data: merchant });
    } catch (err: unknown) {
      if (isUniqueViolation(err)) {
        next(new ApiError(409, "conflict", "merchant name already exists"));
        return;
      }
      next(err);
    }
  });

  router.delete("/merchants/:merchantId", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const keys = await query<KeyRow>(pool, "SELECT id, merchant_id, key_hash, status FROM api_keys WHERE merchant_id = $1", [
        merchantId,
      ]);
      const deleted = await pool.query("DELETE FROM merchants WHERE id = $1 RETURNING id", [merchantId]);
      if (deleted.rowCount === 0) {
        throw new ApiError(404, "not_found", "merchant not found");
      }
      await deleteMerchantState(
        redis,
        merchantId,
        keys.map((k) => k.key_hash),
      );
      await publishUpdate(redis, channel, { type: "merchant.deleted", merchant_id: merchantId });
      res.status(204).send();
    } catch (err) {
      next(err);
    }
  });

  router.get("/limits/:merchantId", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const limits = await loadLimits(pool, merchantId);
      res.json({ data: limits });
    } catch (err) {
      next(err);
    }
  });

  router.put("/limits/:merchantId", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const parsed = limitsSchema.safeParse(req.body);
      if (!parsed.success) {
        throw new ApiError(400, "invalid_request", "invalid limits", parsed.error.flatten());
      }
      await loadMerchant(pool, merchantId);
      const p = parsed.data;
      await pool.query(
        `INSERT INTO merchant_limits (
            merchant_id, algorithm, limit_count, window_seconds, burst, refill_rate,
            spend_limit_cents, spend_window_seconds, velocity_limit, velocity_window_seconds,
            fraud_flag_zscore, fraud_block_zscore, fraud_card_flag, fraud_card_block,
            fraud_velocity_flag, fraud_velocity_block, updated_at
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16, now())
         ON CONFLICT (merchant_id) DO UPDATE SET
            algorithm = EXCLUDED.algorithm,
            limit_count = EXCLUDED.limit_count,
            window_seconds = EXCLUDED.window_seconds,
            burst = EXCLUDED.burst,
            refill_rate = EXCLUDED.refill_rate,
            spend_limit_cents = EXCLUDED.spend_limit_cents,
            spend_window_seconds = EXCLUDED.spend_window_seconds,
            velocity_limit = EXCLUDED.velocity_limit,
            velocity_window_seconds = EXCLUDED.velocity_window_seconds,
            fraud_flag_zscore = EXCLUDED.fraud_flag_zscore,
            fraud_block_zscore = EXCLUDED.fraud_block_zscore,
            fraud_card_flag = EXCLUDED.fraud_card_flag,
            fraud_card_block = EXCLUDED.fraud_card_block,
            fraud_velocity_flag = EXCLUDED.fraud_velocity_flag,
            fraud_velocity_block = EXCLUDED.fraud_velocity_block,
            updated_at = now()`,
        [
          merchantId,
          p.algorithm,
          p.limit,
          p.window_seconds,
          p.burst,
          p.refill_rate,
          p.spend_limit_cents,
          p.spend_window_seconds,
          p.velocity_limit,
          p.velocity_window_seconds,
          p.fraud_flag_zscore,
          p.fraud_block_zscore,
          p.fraud_card_flag,
          p.fraud_card_block,
          p.fraud_velocity_flag,
          p.fraud_velocity_block,
        ],
      );
      await syncMerchant(pool, redis, channel, merchantId, paymentsUrl, "limits.updated");
      const limits = await loadLimits(pool, merchantId);
      res.json({ data: limits });
    } catch (err) {
      next(err);
    }
  });

  router.get("/merchants/:merchantId/api-keys", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      await loadMerchant(pool, merchantId);
      const page = parsePageQuery(req.query as Record<string, unknown>);
      const params: unknown[] = [merchantId];
      let cursorClause = "";
      if (page.cursor) {
        params.push(page.cursor.createdAt, page.cursor.id);
        cursorClause = `AND (created_at, id) > ($2::timestamptz, $3::uuid)`;
      }
      params.push(page.limit + 1);
      const rows = await query<ApiKeyPublic & { key_prefix: string }>(
        pool,
        `SELECT id, merchant_id, name, key_prefix AS prefix, status, created_at, revoked_at,
                created_at::text AS cursor_ts
           FROM api_keys
          WHERE merchant_id = $1
            ${cursorClause}
          ORDER BY created_at ASC, id ASC
          LIMIT $${params.length}`,
        params,
      );
      res.json(pageResult(rows, page.limit));
    } catch (err) {
      next(err);
    }
  });

  router.post("/merchants/:merchantId/api-keys", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const parsed = keyCreate.safeParse(req.body ?? {});
      if (!parsed.success) {
        throw new ApiError(400, "invalid_request", "invalid api key", parsed.error.flatten());
      }
      await loadMerchant(pool, merchantId);
      const generated = generateApiKey();
      const rows = await query<KeyRow & { name: string; key_prefix: string; created_at: Date; revoked_at: Date | null }>(
        pool,
        `INSERT INTO api_keys (merchant_id, name, key_hash, key_prefix, status)
         VALUES ($1, $2, $3, $4, 'active')
         RETURNING id, merchant_id, name, key_hash, key_prefix, status, created_at, revoked_at`,
        [merchantId, parsed.data.name, hashApiKey(generated.raw), generated.prefix],
      );
      await writeKey(redis, rows[0]);
      await publishUpdate(redis, channel, { type: "key.created", merchant_id: merchantId });
      res.setHeader("Location", `/v1/merchants/${merchantId}/api-keys/${rows[0].id}`);
      res.status(201).json({
        data: {
          id: rows[0].id,
          merchant_id: rows[0].merchant_id,
          name: rows[0].name,
          prefix: rows[0].key_prefix,
          status: rows[0].status,
          created_at: rows[0].created_at,
          revoked_at: rows[0].revoked_at,
          secret: generated.raw,
        },
      });
    } catch (err) {
      next(err);
    }
  });

  router.post("/merchants/:merchantId/api-keys/:keyId/rotate", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const keyId = parseId(req.params.keyId, "keyId");
      const existing = await query<KeyRow & { name: string }>(
        pool,
        "SELECT id, merchant_id, name, key_hash, status FROM api_keys WHERE id = $1 AND merchant_id = $2",
        [keyId, merchantId],
      );
      if (existing.length === 0) {
        throw new ApiError(404, "not_found", "api key not found");
      }
      if (existing[0].status !== "active") {
        throw new ApiError(409, "conflict", "cannot rotate a revoked api key");
      }

      const generated = generateApiKey();
      const created = await withTransaction(pool, async (client) => {
        await client.query(`UPDATE api_keys SET status = 'revoked', revoked_at = now() WHERE id = $1`, [keyId]);
        const inserted = await client.query(
          `INSERT INTO api_keys (merchant_id, name, key_hash, key_prefix, status)
           VALUES ($1, $2, $3, $4, 'active')
           RETURNING id, merchant_id, name, key_prefix, status, created_at, revoked_at, key_hash`,
          [merchantId, existing[0].name, hashApiKey(generated.raw), generated.prefix],
        );
        return inserted.rows[0];
      });

      await writeKey(redis, { ...existing[0], status: "revoked" });
      await writeKey(redis, created);
      await publishUpdate(redis, channel, { type: "key.rotated", merchant_id: merchantId });
      res.status(201).json({
        data: {
          id: created.id,
          merchant_id: created.merchant_id,
          name: created.name,
          prefix: created.key_prefix,
          status: created.status,
          created_at: created.created_at,
          revoked_at: created.revoked_at,
          secret: generated.raw,
        },
      });
    } catch (err) {
      next(err);
    }
  });

  router.delete("/merchants/:merchantId/api-keys/:keyId", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      const keyId = parseId(req.params.keyId, "keyId");
      const rows = await query<KeyRow>(
        pool,
        `UPDATE api_keys
            SET status = 'revoked', revoked_at = now()
          WHERE id = $1 AND merchant_id = $2 AND status = 'active'
          RETURNING id, merchant_id, key_hash, status`,
        [keyId, merchantId],
      );
      if (rows.length === 0) {
        const existing = await query(pool, "SELECT id FROM api_keys WHERE id = $1 AND merchant_id = $2", [keyId, merchantId]);
        if (existing.length === 0) {
          throw new ApiError(404, "not_found", "api key not found");
        }
        throw new ApiError(409, "conflict", "api key is already revoked");
      }
      await writeKey(redis, rows[0]);
      await publishUpdate(redis, channel, { type: "key.revoked", merchant_id: merchantId });
      res.json({ data: { id: keyId, merchant_id: merchantId, status: "revoked" } });
    } catch (err) {
      next(err);
    }
  });

  router.get("/merchants/:merchantId/usage", async (req, res, next) => {
    try {
      const merchantId = parseId(req.params.merchantId, "merchantId");
      await loadMerchant(pool, merchantId);
      const usage = await readUsage(redis, merchantId);
      res.json({ data: usage });
    } catch (err) {
      next(err);
    }
  });

  router.get("/alerts", async (req, res, next) => {
    try {
      const page = parsePageQuery(req.query as Record<string, unknown>);
      const params: unknown[] = [];
      let where = "";
      if (typeof req.query.merchant_id === "string" && req.query.merchant_id) {
        params.push(parseId(req.query.merchant_id, "merchant_id"));
        where = `WHERE a.merchant_id = $1`;
      }
      if (page.cursor) {
        params.push(page.cursor.createdAt, page.cursor.id);
        where += `${where ? " AND" : " WHERE"} (a.created_at, a.id) < ($${params.length - 1}::timestamptz, $${params.length}::uuid)`;
      }
      params.push(page.limit + 1);
      const rows = await query<{
        id: string;
        merchant_id: string;
        action: string;
        rule: string;
        detail: string;
        payload: unknown;
        created_at: Date;
        cursor_ts: string;
      }>(
        pool,
        `SELECT a.id, a.merchant_id, a.action, a.rule, a.detail, a.payload, a.created_at,
                a.created_at::text AS cursor_ts
           FROM alerts a
           ${where}
           ORDER BY a.created_at DESC, a.id DESC
           LIMIT $${params.length}`,
        params,
      );
      res.json(pageResult(rows, page.limit));
    } catch (err) {
      next(err);
    }
  });

  return router;
}

function parseId(value: string, field: string): string {
  const parsed = uuid.safeParse(value);
  if (!parsed.success) {
    throw new ApiError(400, "invalid_request", `${field} must be a UUID`);
  }
  return parsed.data;
}

async function loadMerchant(pool: Pool, id: string): Promise<MerchantRow> {
  const rows = await query<MerchantRow>(
    pool,
    `SELECT id, name, webhook_url, enabled, created_at, updated_at
       FROM merchants
      WHERE id = $1`,
    [id],
  );
  if (!rows[0]) {
    throw new ApiError(404, "not_found", "merchant not found");
  }
  return rows[0];
}

async function loadLimits(pool: Pool, merchantId: string) {
  const rows = await query(
    pool,
    `SELECT merchant_id, algorithm, limit_count AS limit, window_seconds, burst, refill_rate,
            spend_limit_cents, spend_window_seconds, velocity_limit, velocity_window_seconds,
            fraud_flag_zscore, fraud_block_zscore, fraud_card_flag, fraud_card_block,
            fraud_velocity_flag, fraud_velocity_block, updated_at
       FROM merchant_limits WHERE merchant_id = $1`,
    [merchantId],
  );
  if (!rows[0]) {
    throw new ApiError(404, "not_found", "limits not found");
  }
  return rows[0];
}

async function syncMerchant(
  pool: Pool,
  redis: Redis,
  channel: string,
  merchantId: string,
  paymentsUrl: string,
  type: string,
) {
  const rows = await query<LimitRow>(
    pool,
    `SELECT m.id AS merchant_id, m.name, m.webhook_url, m.webhook_secret, m.enabled,
            l.algorithm, l.limit_count, l.window_seconds, l.burst, l.refill_rate,
            l.spend_limit_cents, l.spend_window_seconds, l.velocity_limit, l.velocity_window_seconds,
            l.fraud_flag_zscore, l.fraud_block_zscore, l.fraud_card_flag, l.fraud_card_block,
            l.fraud_velocity_flag, l.fraud_velocity_block
       FROM merchants m
       JOIN merchant_limits l ON l.merchant_id = m.id
      WHERE m.id = $1`,
    [merchantId],
  );
  if (rows[0]) {
    await writePolicy(redis, rows[0], paymentsUrl);
  }
  await publishUpdate(redis, channel, { type, merchant_id: merchantId });
}

function isUniqueViolation(err: unknown): boolean {
  return typeof err === "object" && err !== null && "code" in err && (err as { code: string }).code === "23505";
}
