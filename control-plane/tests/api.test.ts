import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import request from "supertest";
import Redis from "ioredis";
import { createPool, migrate } from "../src/db";
import { createApp } from "../src/app";
import { hashApiKey } from "../src/hash";
import type { Pool } from "pg";

const databaseUrl =
  process.env.DATABASE_URL ?? "postgres://payments:payments@127.0.0.1:5432/payments_test";
const redisUrl = process.env.REDIS_URL ?? "redis://localhost:6379";
const adminKey = "test-admin-key";

let pool: Pool;
let redis: Redis;
let app: ReturnType<typeof createApp>;

beforeAll(async () => {
  pool = createPool(databaseUrl);
  redis = new Redis(redisUrl);
  await migrate(pool);
  app = createApp({
    pool,
    redis,
    adminApiKey: adminKey,
    channel: "pay:policy-updates",
    paymentsUrl: "http://payments:8081",
    logLevel: "silent",
  });
});

beforeEach(async () => {
  await pool.query("TRUNCATE api_keys, merchant_limits, merchants CASCADE");
  await pool.query("DELETE FROM alerts");
  const keys = await redis.keys("pay:*");
  if (keys.length > 0) {
    await redis.del(...keys);
  }
});

afterAll(async () => {
  await redis.quit();
  await pool.end();
});

function admin() {
  return { "X-Admin-Key": adminKey };
}

describe("control plane REST API", () => {
  it("rejects unauthenticated requests with a consistent error envelope", async () => {
    const res = await request(app).get("/v1/merchants");
    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe("unauthorized");
  });

  it("serves the OpenAPI spec", async () => {
    const res = await request(app).get("/openapi.yaml");
    expect(res.status).toBe(200);
    expect(res.text).toContain("Payments API Gateway Control Plane");
    expect(res.text).toContain("/v1/merchants/{merchantId}/api-keys");
  });

  it("creates a merchant with default limits and syncs Redis", async () => {
    const res = await request(app).post("/v1/merchants").set(admin()).send({ name: "acme" });

    expect(res.status).toBe(201);
    expect(res.headers.location).toBe(`/v1/merchants/${res.body.data.id}`);
    expect(res.body.data.name).toBe("acme");
    expect(res.body.data.webhook_secret).toMatch(/^whsec_/);

    const cached = await redis.get(`pay:merchant:${res.body.data.id}:policy`);
    expect(cached).toBeTruthy();
    const policy = JSON.parse(cached!);
    expect(policy.algorithm).toBe("token_bucket");
    expect(policy.spend_limit_cents).toBeGreaterThan(0);
  });

  it("creates, rotates, and revokes API keys without storing plaintext", async () => {
    const merchant = await request(app).post("/v1/merchants").set(admin()).send({ name: "keys-co" });
    const merchantId = merchant.body.data.id;

    const created = await request(app)
      .post(`/v1/merchants/${merchantId}/api-keys`)
      .set(admin())
      .send({ name: "primary" });
    expect(created.status).toBe(201);
    expect(created.body.data.secret).toMatch(/^pk_/);

    const hash = hashApiKey(created.body.data.secret);
    const stored = await pool.query("SELECT key_hash FROM api_keys WHERE id = $1", [created.body.data.id]);
    expect(stored.rows[0].key_hash).toBe(hash);

    const rotated = await request(app)
      .post(`/v1/merchants/${merchantId}/api-keys/${created.body.data.id}/rotate`)
      .set(admin());
    expect(rotated.status).toBe(201);
    expect(rotated.body.data.secret).not.toBe(created.body.data.secret);

    const revoked = await request(app)
      .delete(`/v1/merchants/${merchantId}/api-keys/${rotated.body.data.id}`)
      .set(admin());
    expect(revoked.status).toBe(200);
    expect(revoked.body.data.status).toBe("revoked");
  });

  it("replaces merchant limits and publishes the change", async () => {
    const merchant = await request(app).post("/v1/merchants").set(admin()).send({ name: "limits-co" });
    const merchantId = merchant.body.data.id;

    const updated = await request(app).put(`/v1/limits/${merchantId}`).set(admin()).send({
      algorithm: "sliding_window",
      limit: 50,
      window_seconds: 30,
      burst: 50,
      refill_rate: 2,
      spend_limit_cents: 250000,
      spend_window_seconds: 600,
      velocity_limit: 20,
      velocity_window_seconds: 60,
    });
    expect(updated.status).toBe(200);
    expect(updated.body.data.algorithm).toBe("sliding_window");

    const cached = JSON.parse((await redis.get(`pay:merchant:${merchantId}:policy`))!);
    expect(cached.algorithm).toBe("sliding_window");
    expect(Number(cached.spend_limit_cents)).toBe(250000);
  });

  it("returns live usage and stored alerts", async () => {
    const merchant = await request(app).post("/v1/merchants").set(admin()).send({ name: "metrics-co" });
    const merchantId = merchant.body.data.id;

    await redis.set(`pay:metrics:${merchantId}:requests`, 9);
    await redis.set(`pay:metrics:${merchantId}:allowed`, 7);
    await redis.set(`pay:metrics:${merchantId}:limited`, 2);
    await redis.set(`pay:metrics:${merchantId}:spend_cents`, 4400);

    const usage = await request(app).get(`/v1/merchants/${merchantId}/usage`).set(admin());
    expect(usage.status).toBe(200);
    expect(usage.body.data.spend_cents).toBe(4400);

    await pool.query(
      `INSERT INTO alerts (merchant_id, action, rule, detail, payload)
       VALUES ($1, 'flag', 'amount_zscore', 'amount z-score 3.40', '{}'::jsonb)`,
      [merchantId],
    );
    const alerts = await request(app).get(`/v1/alerts?merchant_id=${merchantId}`).set(admin());
    expect(alerts.status).toBe(200);
    expect(alerts.body.data[0].rule).toBe("amount_zscore");
  });
});
