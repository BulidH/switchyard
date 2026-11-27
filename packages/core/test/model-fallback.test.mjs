import { test } from "node:test";
import assert from "node:assert/strict";
import {
  MODEL_FALLBACK_REASONS,
  modelFallbackConfig,
  modelFallbackReason,
  probeStreamFirstChunk,
  runWithModelFallback
} from "../src/model-fallback.mjs";

const config = {
  providers: [
    { id: "od", apiFormat: "openai_chat", baseUrl: "http://upstream" }
  ],
  models: [
    { id: "od/eco", providerId: "od", upstreamModel: "eco", fallbackModelId: "od/flash" },
    { id: "od/flash", providerId: "od", upstreamModel: "flash" }
  ]
};

const ecoModel = config.models[0];
const ecoRoute = { provider: config.providers[0], model: ecoModel, upstreamModel: "eco" };

function streamOf(chunks, { delayMs = 0 } = {}) {
  return new ReadableStream({
    async start(controller) {
      for (const chunk of chunks) {
        if (delayMs) await new Promise((resolve) => setTimeout(resolve, delayMs));
        controller.enqueue(new TextEncoder().encode(chunk));
      }
      controller.close();
    }
  });
}

test("no fallback configured dispatches primary only", async () => {
  const calls = [];
  const result = await runWithModelFallback({
    primaryRoute: { ...ecoRoute, model: { id: "od/solo", providerId: "od" } },
    config,
    stream: false,
    dispatch: async (route) => {
      calls.push(route.upstreamModel);
      return { kind: "json", status: 200, payload: { ok: true } };
    }
  });
  assert.equal(result.kind, "json");
  assert.deepEqual(calls, ["eco"]);
});

test("recoverable error falls back to configured model once", async () => {
  const calls = [];
  const result = await runWithModelFallback({
    primaryRoute: ecoRoute,
    config,
    stream: false,
    dispatch: async (route) => {
      calls.push(route.upstreamModel);
      if (route.upstreamModel === "eco") return { kind: "error", status: 503, payload: { error: "unavailable" } };
      return { kind: "json", status: 200, payload: { ok: true } };
    }
  });
  assert.equal(result.kind, "json");
  assert.equal(result.modelFallback.reason, MODEL_FALLBACK_REASONS.UPSTREAM_ERROR);
  assert.equal(result.modelFallback.fromModelId, "od/eco");
  assert.equal(result.modelFallback.toModelId, "od/flash");
  assert.deepEqual(calls, ["eco", "flash"]);
});

test("DLP 400 falls back by default", async () => {
  const calls = [];
  const result = await runWithModelFallback({
    primaryRoute: ecoRoute,
    config,
    stream: false,
    dispatch: async (route) => {
      calls.push(route.upstreamModel);
      if (route.upstreamModel === "eco") return { kind: "error", status: 400, payload: { error: "敏感信息-公网IPv4" } };
      return { kind: "json", status: 200, payload: { ok: true } };
    }
  });
  assert.equal(result.kind, "json");
  assert.equal(result.modelFallback.reason, MODEL_FALLBACK_REASONS.UPSTREAM_ERROR);
  assert.deepEqual(calls, ["eco", "flash"]);
});

test("non-recoverable status does not fall back", async () => {
  let calls = 0;
  const result = await runWithModelFallback({
    primaryRoute: ecoRoute,
    config,
    stream: false,
    dispatch: async () => {
      calls += 1;
      return { kind: "error", status: 403, payload: { error: "forbidden" } };
    }
  });
  assert.equal(result.status, 403);
  assert.equal(calls, 1);
  assert.equal(result.modelFallback, undefined);
});

test("fallbackOnError=false only allows timeout fallback", () => {
  const cfg = modelFallbackConfig({ id: "m", fallbackModelId: "x", fallbackOnError: false });
  assert.equal(cfg.onError, false);
  assert.equal(modelFallbackReason({ kind: "error", status: 503 }, cfg), "");
  assert.equal(cfg.statuses.has(503), true);
});

test("stream first-chunk timeout falls back before any downstream output", async () => {
  const calls = [];
  let primaryBody;
  const result = await runWithModelFallback({
    primaryRoute: { ...ecoRoute, model: { ...ecoModel, fallbackTimeoutMs: 40 } },
    config,
    stream: true,
    dispatch: async (route) => {
      calls.push(route.upstreamModel);
      if (route.upstreamModel === "eco") {
        primaryBody = new ReadableStream({
          async pull(controller) {
            await new Promise((resolve) => setTimeout(resolve, 120));
            controller.enqueue(new TextEncoder().encode("data: late\n\n"));
            controller.close();
          }
        });
        return { kind: "stream", upstream: new Response(primaryBody, { status: 200 }) };
      }
      return { kind: "stream", upstream: new Response(streamOf(["data: fast\n\n"]), { status: 200 }) };
    }
  });
  assert.equal(result.modelFallback.reason, MODEL_FALLBACK_REASONS.TIMEOUT);
  assert.deepEqual(calls, ["eco", "flash"]);
  const text = await result.upstream.text();
  assert.match(text, /fast/);
});

test("probeStreamFirstChunk keeps the first chunk when it arrives in time", async () => {
  const upstream = new Response(streamOf(["data: one\n\n", "data: two\n\n"]), { status: 200 });
  const probed = await probeStreamFirstChunk(upstream, { timeoutMs: 200 });
  assert.equal(probed.timedOut, false);
  const text = await probed.stream.text();
  assert.match(text, /data: one/);
  assert.match(text, /data: two/);
});

test("stream that closes before emitting content falls back", async () => {
  const calls = [];
  const result = await runWithModelFallback({
    primaryRoute: ecoRoute,
    config,
    stream: true,
    dispatch: async (route) => {
      calls.push(route.upstreamModel);
      if (route.upstreamModel === "eco") {
        return { kind: "stream", upstream: new Response(streamOf([]), { status: 200 }) };
      }
      return { kind: "stream", upstream: new Response(streamOf(["data: fallback\n\n"]), { status: 200 }) };
    }
  });
  assert.equal(result.modelFallback.reason, MODEL_FALLBACK_REASONS.STREAM_EOF);
  assert.deepEqual(calls, ["eco", "flash"]);
  assert.match(await result.upstream.text(), /fallback/);
});

test("non-stream request timeout falls back", async () => {
  const calls = [];
  const result = await runWithModelFallback({
    primaryRoute: { ...ecoRoute, model: { ...ecoModel, fallbackTimeoutMs: 40 } },
    config,
    stream: false,
    dispatch: async (route, { signal }) => {
      calls.push(route.upstreamModel);
      if (route.upstreamModel === "eco") {
        return await new Promise((_, reject) => {
          const fail = () => reject(Object.assign(new Error("aborted"), { name: "AbortError" }));
          if (signal?.aborted) return fail();
          signal?.addEventListener("abort", fail, { once: true });
        });
      }
      return { kind: "json", status: 200, payload: { ok: true } };
    }
  });
  assert.equal(result.kind, "json");
  assert.equal(result.modelFallback.reason, MODEL_FALLBACK_REASONS.TIMEOUT);
  assert.equal(result.modelFallback.firstChunkMs, null);
  assert.deepEqual(calls, ["eco", "flash"]);
});
