import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import http from "node:http";
import { createServer } from "../src/server.mjs";

function writeTempConfig(content) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "lls-fallback-"));
  const p = path.join(tmp, "config.json");
  fs.writeFileSync(p, JSON.stringify(content, null, 2));
  process.env.SWITCHYARD_CONFIG = p;
  return { tmp };
}

async function listen(server) {
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return server.address().port;
}

test("server falls back to configured model on recoverable upstream error", async (t) => {
  const seen = [];
  const upstream = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      const model = JSON.parse(body || "{}").model;
      seen.push(model);
      if (model === "eco") {
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: { message: "eco busy" } }));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ id: "chatcmpl-1", choices: [{ message: { role: "assistant", content: "from flash" } }] }));
    });
  });
  const upPort = await listen(upstream);
  const { tmp } = writeTempConfig({
    host: "127.0.0.1",
    port: 0,
    providers: [{ id: "p", apiFormat: "openai_chat", baseUrl: `http://127.0.0.1:${upPort}/v1` }],
    models: [
      { id: "p/eco", providerId: "p", upstreamModel: "eco", fallbackModelId: "p/flash", retry: { enabled: false } },
      { id: "p/flash", providerId: "p", upstreamModel: "flash" }
    ],
    clients: { "generic-openai": { enabled: true, allowedModels: ["*"] } }
  });

  const server = createServer();
  const port = await listen(server);
  t.after(async () => {
    await new Promise((r) => server.close(r));
    await new Promise((r) => upstream.close(r));
    fs.rmSync(tmp, { recursive: true, force: true });
  });

  const res = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ model: "p/eco", messages: [{ role: "user", content: "hi" }] })
  });
  assert.equal(res.status, 200);
  const payload = await res.json();
  assert.equal(payload.choices[0].message.content, "from flash");
  assert.deepEqual(seen, ["eco", "flash"]);
});

test("server falls back before streaming output when first chunk is too slow", async (t) => {
  const upstream = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", async () => {
      const model = JSON.parse(body || "{}").model;
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      if (model === "eco") {
        await new Promise((r) => setTimeout(r, 300));
        if (!res.destroyed) res.write("data: {\"choices\":[{\"delta\":{\"content\":\"late eco\"}}]}\n\n");
        if (!res.destroyed) res.write("data: [DONE]\n\n");
        res.end();
        return;
      }
      res.write("data: {\"choices\":[{\"delta\":{\"content\":\"fast flash\"}}]}\n\n");
      res.write("data: [DONE]\n\n");
      res.end();
    });
  });
  const upPort = await listen(upstream);
  const { tmp } = writeTempConfig({
    host: "127.0.0.1",
    port: 0,
    providers: [{ id: "p", apiFormat: "openai_chat", baseUrl: `http://127.0.0.1:${upPort}/v1` }],
    models: [
      { id: "p/eco", providerId: "p", upstreamModel: "eco", fallbackModelId: "p/flash", fallbackTimeoutMs: 60, retry: { enabled: false } },
      { id: "p/flash", providerId: "p", upstreamModel: "flash" }
    ],
    clients: { "generic-openai": { enabled: true, allowedModels: ["*"] } }
  });

  const server = createServer();
  const port = await listen(server);
  t.after(async () => {
    await new Promise((r) => server.close(r));
    await new Promise((r) => upstream.close(r));
    fs.rmSync(tmp, { recursive: true, force: true });
  });

  const res = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ model: "p/eco", stream: true, messages: [{ role: "user", content: "hi" }] })
  });
  assert.equal(res.status, 200);
  const text = await res.text();
  assert.match(text, /fast flash/);
  assert.doesNotMatch(text, /late eco/);
  assert.match(text, /\[DONE\]/);
});

test("server falls back across providers on an upstream 400 (DLP block)", async (t) => {
  const seen = [];
  const primary = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      seen.push({ provider: "ke", model: JSON.parse(body || "{}").model });
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "敏感信息-公网IPv4-abc" }));
    });
  });
  const fallback = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      seen.push({ provider: "od", model: JSON.parse(body || "{}").model });
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ id: "chatcmpl-2", choices: [{ message: { role: "assistant", content: "from openDesign" } }] }));
    });
  });
  const kePort = await listen(primary);
  const odPort = await listen(fallback);
  const { tmp } = writeTempConfig({
    host: "127.0.0.1",
    port: 0,
    providers: [
      { id: "ke", apiFormat: "openai_chat", baseUrl: `http://127.0.0.1:${kePort}/v1` },
      { id: "od", apiFormat: "openai_chat", baseUrl: `http://127.0.0.1:${odPort}/v1` }
    ],
    models: [
      { id: "ke/Deepseek-V4.1-Flash", providerId: "ke", upstreamModel: "Deepseek-V4.1-Flash", fallbackModelId: "od/deepseek-v4.1-flash-eco", retry: { enabled: false } },
      { id: "od/deepseek-v4.1-flash-eco", providerId: "od", upstreamModel: "deepseek-v4.1-flash-eco" }
    ],
    clients: { "generic-openai": { enabled: true, allowedModels: ["*"] } }
  });

  const server = createServer();
  const port = await listen(server);
  t.after(async () => {
    await new Promise((r) => server.close(r));
    await new Promise((r) => primary.close(r));
    await new Promise((r) => fallback.close(r));
    fs.rmSync(tmp, { recursive: true, force: true });
  });

  const res = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ model: "ke/Deepseek-V4.1-Flash", messages: [{ role: "user", content: "hi" }] })
  });
  assert.equal(res.status, 200);
  const payload = await res.json();
  assert.equal(payload.choices[0].message.content, "from openDesign");
  assert.deepEqual(seen, [
    { provider: "ke", model: "Deepseek-V4.1-Flash" },
    { provider: "od", model: "deepseek-v4.1-flash-eco" }
  ]);
});
