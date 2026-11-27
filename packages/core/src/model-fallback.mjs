// 模型级降级（fallback model）。
//
// 当某个模型在「上游可恢复错误」或「首包/整请求超时」时，可以改用一个更稳定
// 的模型重发本次请求。约束：
//   - 只允许一跳，fallback 到的模型自身配置会被忽略，避免 A→B→A 循环；
//   - 流式请求只在上游还没向客户端写出任何内容前切换（这里通过探测首包实现）；
//   - 触发超时必须显式配置，避免悄悄改变正常请求的等待时间。

import { resolveRoute } from "./router.mjs";

// 400 也默认纳入：上游内容安全/DLP（如 KE 的「敏感信息-公网IPv4」）常用 400 拒绝，
// 这类拒绝在写出任何内容前就能改成兜底模型重跑。普通参数错误也会重跑一次，
// 由用户通过 fallbackOnError=false 或 fallbackStatuses 精确关闭/收窄。
export const MODEL_FALLBACK_DEFAULT_STATUSES = Object.freeze([0, 400, 429, 500, 502, 503, 504]);

export const MODEL_FALLBACK_REASONS = Object.freeze({
  UPSTREAM_ERROR: "upstream-error",
  STATUS: "upstream-status",
  TIMEOUT: "timeout",
  STREAM_EOF: "stream-eof"
});

const MAX_TIMEOUT_MS = 30 * 60 * 1000;

function finiteInt(value) {
  const n = Number(value);
  return Number.isFinite(n) ? Math.trunc(n) : NaN;
}

/** 读取模型上的降级配置；未配置 fallbackModelId 时返回 null。 */
export function modelFallbackConfig(model) {
  const modelId = String(model?.id || "").trim();
  const fallbackModelId = String(model?.fallbackModelId || "").trim();
  if (!fallbackModelId || fallbackModelId === modelId) return null;
  const statuses = Array.isArray(model?.fallbackStatuses) && model.fallbackStatuses.length
    ? model.fallbackStatuses.map((item) => finiteInt(item)).filter((n) => Number.isFinite(n))
    : [...MODEL_FALLBACK_DEFAULT_STATUSES];
  const rawTimeout = finiteInt(model?.fallbackTimeoutMs);
  const timeoutMs = Number.isFinite(rawTimeout) ? Math.min(MAX_TIMEOUT_MS, Math.max(0, rawTimeout)) : 0;
  return {
    modelId: fallbackModelId,
    statuses: new Set(statuses),
    timeoutMs,
    onError: model?.fallbackOnError !== false
  };
}

/** 解析降级目标；不做客户端可见性过滤——它是模型自身的内部兜底。 */
export function resolveFallbackRoute(config, fallbackModelId) {
  if (!config || !Array.isArray(config.models) || !Array.isArray(config.providers)) return null;
  return resolveRoute(config, fallbackModelId) || null;
}

function statusOf(result) {
  if (!result) return 0;
  if (result.kind === "error") return Number(result.status) || 0;
  if (result.kind === "stream") return Number(result.upstream?.status) || 0;
  if (result.kind === "json") return Number(result.status) || 0;
  return 0;
}

/** 根据 dispatch 结果判断是否需要降级。 */
export function modelFallbackReason(result, config) {
  if (!config || !result || !config.onError) return "";
  if (result.kind === "error") {
    return config.statuses.has(statusOf(result)) ? MODEL_FALLBACK_REASONS.UPSTREAM_ERROR : "";
  }
  if (result.kind === "stream" && result.upstream?.ok === false) {
    return config.statuses.has(statusOf(result)) ? MODEL_FALLBACK_REASONS.STATUS : "";
  }
  return "";
}

function linkAbortSignal(signal) {
  const controller = new AbortController();
  if (!signal) return { controller, dispose() {} };
  if (signal.aborted) controller.abort(signal.reason);
  const onAbort = () => controller.abort(signal.reason);
  signal.addEventListener("abort", onAbort, { once: true });
  return {
    controller,
    dispose() {
      signal.removeEventListener("abort", onAbort);
    }
  };
}

function rebuildStream(upstream, firstChunk, reader) {
  // firstChunk 可能是已读到的分片，也可能是「仍在等待」的 read() Promise：
  // 探测超时但决定不降级时，必须把这次挂起读取接回下游，不能丢数据。
  let pending = firstChunk;
  const takePending = async () => {
    const value = pending;
    pending = null;
    return typeof value?.then === "function" ? await value : value;
  };
  const body = new ReadableStream({
    async pull(controller) {
      if (pending) {
        let chunk;
        try {
          chunk = await takePending();
        } catch (err) {
          controller.error(err);
          return;
        }
        if (chunk?.done) controller.close();
        else if (chunk?.value != null) controller.enqueue(chunk.value);
        return;
      }
      const next = await reader.read();
      if (next.done) controller.close();
      else controller.enqueue(next.value);
    },
    async cancel(reason) {
      try { await reader.cancel(reason); } catch {}
    }
  });
  return new Response(body, {
    status: upstream.status,
    statusText: upstream.statusText,
    headers: upstream.headers
  });
}

/**
 * 探测流式响应首包。超时返回 { stream, timedOut: true, firstChunkMs }，
 * 此时原响应已取消，调用方可以安全地改用降级模型。
 */
export async function probeStreamFirstChunk(upstream, {
  timeoutMs = 0,
  signal,
  now,
  label = "upstream stream",
  detectEmptyClose = false,
  stallTimeoutMs = 10_000
} = {}) {
  if (!upstream || typeof upstream.body?.getReader !== "function") {
    return { stream: upstream, timedOut: false, firstChunkMs: null, emptyClose: Boolean(detectEmptyClose) };
  }
  if (!(timeoutMs > 0) && !detectEmptyClose) {
    return { stream: upstream, timedOut: false, firstChunkMs: null, emptyClose: false };
  }
  const clock = typeof now === "function" ? now : Date.now;
  const started = clock();
  const reader = upstream.body.getReader();
  let timer = null;
  const hasBytes = (chunk) => {
    if (!chunk || chunk.done) return false;
    const value = chunk.value;
    if (value == null) return false;
    if (typeof value.byteLength === "number") return value.byteLength > 0;
    if (typeof value.length === "number") return value.length > 0;
    return true;
  };
  try {
    // Node/fetch 在响应头到达后可能先吐出 0 字节分片；首包超时要看的是
    // 第一段「有内容」的字节，空分片直接跳过。
    while (true) {
      const remaining = timeoutMs > 0 ? timeoutMs - (clock() - started) : Infinity;
      const waitBudget = remaining === Infinity && detectEmptyClose
        ? Math.max(1, stallTimeoutMs - (clock() - started))
        : remaining;
      if (remaining !== Infinity && remaining <= 0) {
        try { await reader.cancel(`first chunk timeout after ${timeoutMs}ms`); } catch {}
        return { stream: upstream, timedOut: true, firstChunkMs: clock() - started, emptyClose: false };
      }
      const read = reader.read().then((chunk) => ({ chunk }), (err) => ({ error: err }));
      const outcome = await Promise.race([
        read,
        new Promise((resolve) => {
          timer = setTimeout(() => resolve({ timedOut: true }), waitBudget);
        })
      ]);
      clearTimeout(timer);
      timer = null;
      if (outcome?.timedOut) {
        if (remaining !== Infinity) {
          // 真正的首包超时（配置了 fallbackTimeoutMs）→ 取消主模型请求，准备降级。
          try { await reader.cancel(`first chunk timeout after ${timeoutMs}ms`); } catch {}
          return { stream: upstream, timedOut: true, firstChunkMs: clock() - started, emptyClose: false };
        }
        // 只是空流探测的兜底等待超时：不降级，把仍在挂起的读取接回下游继续等。
        return {
          stream: rebuildStream(upstream, read, reader),
          timedOut: false,
          firstChunkMs: null,
          emptyClose: false,
          peekStalled: true
        };
      }
      if (outcome?.error) throw outcome.error;
      if (signal?.aborted) throw signal.reason instanceof Error ? signal.reason : Object.assign(new Error("aborted"), { name: "AbortError" });
      const chunk = outcome?.chunk;
      if (hasBytes(chunk) || chunk?.done) {
        return {
          stream: rebuildStream(upstream, chunk, reader),
          timedOut: false,
          firstChunkMs: clock() - started,
          // 上游 200 后还没吐任何内容就 EOF：客户端还什么都没收到，可以安全降级。
          emptyClose: Boolean(chunk?.done) && !hasBytes(chunk)
        };
      }
    }
  } finally {
    if (timer) clearTimeout(timer);
  }
}

/**
 * 以「同模型重试 → 可选降级模型」的顺序执行一次 dispatch。
 *
 * @param {object} args
 * @param {object} args.primaryRoute  { provider, model, upstreamModel }
 * @param {object} [args.config]      完整配置（用于解析 fallback 模型路由）
 * @param {boolean} args.stream       本次是否流式请求
 * @param {AbortSignal} [args.signal] 客户端请求的中断信号
 * @param {(route: object, opts: object) => Promise<object>} args.dispatch
 */
export async function runWithModelFallback({ primaryRoute, config, stream, signal, dispatch }) {
  const model = primaryRoute?.model || null;
  const fallback = modelFallbackConfig(model);
  const fallbackRoute = fallback && config ? resolveFallbackRoute(config, fallback.modelId) : null;
  const canFallback = Boolean(fallbackRoute && fallbackRoute.model.id !== model?.id);

  const runPrimary = async ({ withTimeout }) => {
    if (!withTimeout || !fallback?.timeoutMs) {
      return { result: await dispatch(primaryRoute, { signal }), timedOut: false, elapsedMs: null };
    }
    const started = Date.now();
    const linked = linkAbortSignal(signal);
    let timedOut = false;
    let timer = null;
    const aborted = new Promise((resolve) => {
      timer = setTimeout(() => {
        timedOut = true;
        linked.controller.abort(new Error("model fallback timeout"));
        resolve({ kind: "error", status: 0, payload: { error: `model fallback timeout after ${fallback.timeoutMs}ms` } });
      }, fallback.timeoutMs);
    });
    try {
      const result = await Promise.race([
        Promise.resolve(dispatch(primaryRoute, { signal: linked.controller.signal })).catch((err) => {
          if (timedOut) return { kind: "error", status: 0, payload: { error: String(err?.message || err) } };
          throw err;
        }),
        aborted
      ]);
      return { result, timedOut, elapsedMs: Date.now() - started };
    } finally {
      if (timer) clearTimeout(timer);
      linked.dispose();
    }
  };

  const primary = await runPrimary({ withTimeout: canFallback && Boolean(fallback?.timeoutMs) });
  let result = primary.result;

  if (!canFallback) return result;

  let reason = primary.timedOut ? MODEL_FALLBACK_REASONS.TIMEOUT : modelFallbackReason(result, fallback);
  let firstChunkMs = null;

  // 流式请求：dispatch 返回只代表「拿到响应头」，首包可能还在路上。
  // 用剩余预算检查第一段有内容的字节；超时就说明首包超过阈值。
  // 没配超时时也看一眼首包：上游 200 后立刻断流（还没写出内容）同样要降级，
  // 否则客户端会拿到一个空回合。
  if (!reason && stream && result.kind === "stream" && result.upstream?.ok) {
    const remaining = fallback.timeoutMs > 0
      ? Math.max(1, fallback.timeoutMs - (primary.elapsedMs || 0))
      : 0;
    const probed = await probeStreamFirstChunk(result.upstream, {
      timeoutMs: remaining,
      signal,
      detectEmptyClose: true
    });
    result = { ...result, upstream: probed.stream };
    if (fallback.timeoutMs > 0) firstChunkMs = (primary.elapsedMs || 0) + (probed.firstChunkMs ?? 0);
    if (probed.timedOut) reason = MODEL_FALLBACK_REASONS.TIMEOUT;
    else if (probed.emptyClose) reason = MODEL_FALLBACK_REASONS.STREAM_EOF;
  }

  if (!reason) {
    return firstChunkMs == null ? result : { ...result, firstChunkMs };
  }

  const fallbackResult = await dispatch(fallbackRoute, { signal });
  return {
    ...fallbackResult,
    modelFallback: {
      fromModelId: String(model?.id || ""),
      toModelId: String(fallbackRoute.model.id || ""),
      providerId: String(fallbackRoute.provider?.id || ""),
      reason,
      timeoutMs: fallback.timeoutMs || 0,
      firstChunkMs
    },
    primaryRetryCount: Number(result?.retryCount) || 0,
    primaryStatus: statusOf(result)
  };
}
