import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import {
  Empty,
  createInbox,
  headers as createHeaders,
  nkeyAuthenticator,
  nkeys,
  tokenAuthenticator,
  wsconnect,
} from "@nats-io/nats-core";
import { jetstream } from "@nats-io/jetstream";

const enc = new TextEncoder();
const dec = new TextDecoder();

function reqEnv(name) {
  const value = process.env[name];
  assert(value && value.length > 0, `missing env var ${name}`);
  return value;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function appendLine(path, line) {
  fs.appendFileSync(path, `${line}\n`, "utf8");
}

function sha256Hex(bytes) {
  return crypto.createHash("sha256").update(bytes).digest("hex");
}

function parseReadBatchError(msg) {
  try {
    const body = JSON.parse(dec.decode(msg.data));
    if (body && body.error) {
      return body.error;
    }
  } catch {
    // Non-JSON payload.
  }
  return null;
}

/**
 * Reads one verified batch from `$AB.API.READ.<queue>`.
 *
 * Buffers every record and gap message until a valid `NATS/1.0 204 EOB` arrives
 * with a matching `Autobus-Batch-Count`. If the connection drops, the batch
 * times out, or an error envelope arrives before EOB, throws an error with
 * `partialCount` attached and returns nothing so the caller never advances its
 * cursor on an unverified batch.
 */
async function readVerifiedBatch(nc, queue, reqBody, timeoutMs = 6000) {
  const inbox = createInbox();
  const sub = nc.subscribe(inbox);
  const items = [];
  let eob = null;
  let partialCount = 0;

  let timer = null;
  let timedOut = false;
  const resetTimer = () => {
    if (timer) clearTimeout(timer);
    timer = setTimeout(() => {
      timedOut = true;
      sub.unsubscribe();
    }, timeoutMs);
  };

  try {
    nc.publish(`$AB.API.READ.${queue}`, enc.encode(JSON.stringify(reqBody)), {
      reply: inbox,
    });
    resetTimer();

    for await (const msg of sub) {
      resetTimer();
      const h = msg.headers;
      if (h && h.code === 204) {
        const nextAfter = h.get("Autobus-Next-After");
        const countText = h.get("Autobus-Batch-Count");
        const batchCount = Number(countText);
        if (!nextAfter || !Number.isInteger(batchCount) || batchCount !== items.length) {
          const err = new Error(
            `invalid 204 EOB: nextAfter=${nextAfter} count=${countText} items=${items.length}`,
          );
          err.code = "INCOMPLETE_BATCH";
          err.partialCount = partialCount;
          throw err;
        }
        eob = { nextAfter, batchCount };
        sub.unsubscribe();
        break;
      }
      if (h && h.get("Autobus-Gap")) {
        partialCount += 1;
        items.push({
          type: "gap",
          gap: h.get("Autobus-Gap"),
          nextAfter: h.get("Autobus-Next-After"),
          reason: h.get("Autobus-Gap-Reason") || "",
        });
      } else if (h) {
        partialCount += 1;
        items.push({
          type: "record",
          subject: h.get("Nats-Subject"),
          seq: h.get("Nats-Sequence"),
          timestamp: h.get("Nats-Time-Stamp"),
          cursor: h.get("Autobus-Cursor"),
          msgId: h.get("Nats-Msg-Id") || "",
          xPart: h.get("X-Part") || "",
          xSeq: h.get("X-Seq") || "",
          headers: h,
          payload: dec.decode(msg.data),
          raw: msg.data,
        });
      } else {
        const apiErr = parseReadBatchError(msg);
        const err = new Error(
          apiErr
            ? `read error ${apiErr.code}/${apiErr.err_code} (${apiErr.reason}): ${apiErr.description}`
            : `unexpected non-HMSG reply: ${dec.decode(msg.data)}`,
        );
        err.code = "API_ERROR";
        err.apiError = apiErr;
        err.partialCount = partialCount;
        sub.unsubscribe();
        throw err;
      }
    }
  } finally {
    if (timer) clearTimeout(timer);
    if (!sub.isClosed()) {
      sub.unsubscribe();
    }
  }

  if (eob === null) {
    const err = new Error(
      timedOut
        ? `read timed out without 204 EOB after ${partialCount} item(s)`
        : `subscription closed without 204 EOB after ${partialCount} item(s)`,
    );
    err.code = "MISSING_EOB";
    err.partialCount = partialCount;
    throw err;
  }
  return { items, eob };
}

function serverLabel(nc, status) {
  if (status && typeof status.server === "string" && status.server.length > 0) {
    return status.server;
  }
  if (typeof nc.getServer === "function") {
    return nc.getServer();
  }
  return "unknown";
}

function attachReconnectWatcher(nc, role, eventsPath, counters) {
  const done = (async () => {
    for await (const s of nc.status()) {
      if (s.type === "reconnect") {
        counters[role] += 1;
        appendLine(eventsPath, `reconnected:${role}:${serverLabel(nc, s)}`);
      }
    }
  })();
  done.catch(() => {});
}

// Part 1: connected to node 1 only, publishing with IDs and following the queue
// across SIGTERM of node 1 and SIGKILL of another node.
async function runPart1() {
  const url1 = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const eventsPath = reqEnv("FOREIGN_EVENTS");
  const stopFile = reqEnv("FOREIGN_STOP_FILE");
  const ackedOut = reqEnv("FOREIGN_ACKED_OUT");
  const readOut = reqEnv("FOREIGN_READ_OUT");

  const opts = {
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: true,
    reconnectTimeWait: 100,
    maxReconnectAttempts: -1,
    pingInterval: 5000,
    maxPingOut: 2,
  };

  const pubNc = await wsconnect(opts);
  const subNc = await wsconnect(opts);

  assert(pubNc.info && Array.isArray(pubNc.info.connect_urls), "missing INFO.connect_urls");
  assert(
    pubNc.info.connect_urls.length >= 3,
    `expected >= 3 connect_urls in INFO, got ${JSON.stringify(pubNc.info.connect_urls)}`,
  );

  const reconnects = { pub: 0, sub: 0 };
  attachReconnectWatcher(pubNc, "pub", eventsPath, reconnects);
  attachReconnectWatcher(subNc, "sub", eventsPath, reconnects);
  appendLine(eventsPath, `connected:pub:${serverLabel(pubNc, null)}`);
  appendLine(eventsPath, `connected:sub:${serverLabel(subNc, null)}`);

  const acked = [];
  const readItems = [];
  const seenCursors = new Set();
  let pubDone = false;
  let dupHits = 0;
  let retryableErrors = 0;
  let initialPubSignaled = false;
  let initialReadSignaled = false;

  const publisher = (async () => {
    let seq = 0;
    while (!fs.existsSync(stopFile)) {
      seq += 1;
      const msgId = `p1-${seq}`;
      const payload = `p1-msg-${seq}`;
      const deadline = Date.now() + 90_000;
      let ack = null;

      while (ack === null) {
        if (Date.now() > deadline) {
          throw new Error(`publish ${msgId} did not succeed within 90s`);
        }
        const h = createHeaders();
        h.set("Nats-Msg-Id", msgId);
        h.set("X-Seq", String(seq));
        try {
          const reply = await pubNc.request(queue, enc.encode(payload), {
            headers: h,
            timeout: 3000,
          });
          const parsed = JSON.parse(dec.decode(reply.data));
          if (parsed.error) {
            const code = parsed.error.code;
            const retryable = Boolean(parsed.error.retryable);
            assert(
              retryable || code === 503 || code === 504,
              `unexpected non-retryable publish error for ${msgId}: ${JSON.stringify(parsed)}`,
            );
            retryableErrors += 1;
            await sleep(150);
            continue;
          }
          assert(typeof parsed.cursor === "string" && parsed.cursor.length > 0, `bad ack: ${reply.data}`);
          ack = parsed;
        } catch {
          retryableErrors += 1;
          await sleep(150);
        }
      }

      if (ack.duplicate) {
        dupHits += 1;
      }
      acked.push({ cursor: ack.cursor, msgId, payload });
      appendLine(ackedOut, `${ack.cursor}\t${msgId}\t${payload}`);

      if (!initialPubSignaled && acked.length >= 5) {
        initialPubSignaled = true;
        appendLine(eventsPath, "initial_pub_done");
      }
      await sleep(80);
    }
    pubDone = true;
  })();

  const follower = (async () => {
    let after = null;
    let stopCheckDeadline = null;

    while (true) {
      const req = { batch: 20, max_bytes: 512 * 1024, wait_ms: 1500 };
      if (after !== null) {
        req.after = after;
      }
      try {
        const { items, eob } = await readVerifiedBatch(subNc, queue, req, 5000);
        for (const item of items) {
          assert.equal(
            item.type,
            "record",
            `part 1 expected no gaps, got ${JSON.stringify(item)}`,
          );
          assert(!seenCursors.has(item.cursor), `duplicate cursor received by follower: ${item.cursor}`);
          seenCursors.add(item.cursor);
          readItems.push({
            cursor: item.cursor,
            msgId: item.msgId,
            payload: item.payload,
          });
        }
        after = eob.nextAfter;
        if (!initialReadSignaled && readItems.length >= 5) {
          initialReadSignaled = true;
          appendLine(eventsPath, "initial_read_done");
        }
      } catch {
        await sleep(150);
      }

      if (pubDone) {
        if (stopCheckDeadline === null) {
          stopCheckDeadline = Date.now() + 60_000;
        }
        if (readItems.length >= acked.length) {
          break;
        }
        if (Date.now() > stopCheckDeadline) {
          throw new Error(
            `follower did not catch up: read=${readItems.length} acked=${acked.length}`,
          );
        }
      }
    }
  })();

  await Promise.all([publisher, follower]);

  assert(
    reconnects.pub >= 2,
    `expected publisher to reconnect at least twice (SIGTERM + SIGKILL), got ${reconnects.pub}`,
  );
  assert(
    reconnects.sub >= 1,
    `expected follower to reconnect at least once (SIGTERM of node 1), got ${reconnects.sub}`,
  );
  assert.equal(
    readItems.length,
    acked.length,
    `follower count ${readItems.length} != publisher acked count ${acked.length}`,
  );
  for (let i = 0; i < acked.length; i++) {
    assert.deepEqual(
      readItems[i],
      acked[i],
      `mismatch at record ${i}: read=${JSON.stringify(readItems[i])} acked=${JSON.stringify(acked[i])}`,
    );
  }

  fs.writeFileSync(
    readOut,
    readItems.map((r) => `${r.cursor}\t${r.msgId}\t${r.payload}\n`).join(""),
    "utf8",
  );

  await pubNc.close();
  await subNc.close();
  console.log(
    `part 1 (js): acked=${acked.length} read=${readItems.length} dup_retries=${dupHits} transient_retries=${retryableErrors} reconnects=pub:${reconnects.pub},sub:${reconnects.sub}`,
  );
}

// Part 2a: read the first 2 small batches (batch=3), checkpoint cursor, disconnect.
async function runPart2Pieces() {
  const url = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const cursorFile = reqEnv("FOREIGN_CURSOR_FILE");
  const outPath = reqEnv("FOREIGN_READ_OUT");
  const eobStartFile = reqEnv("FOREIGN_EOB_START_FILE");

  const nc = await wsconnect({
    servers: [url],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: false,
  });

  let after = null;
  const collected = [];
  for (let b = 0; b < 2; b++) {
    const req = { batch: 3, max_bytes: 512 * 1024 };
    if (after !== null) req.after = after;
    const { items, eob } = await readVerifiedBatch(nc, queue, req, 5000);
    assert.equal(items.length, 3, `expected 3 records in batch ${b + 1}, got ${items.length}`);
    for (const item of items) {
      assert.equal(item.type, "record");
      collected.push(item);
    }
    after = eob.nextAfter;
    if (b === 0) {
      fs.writeFileSync(eobStartFile, after, "utf8");
    }
    fs.writeFileSync(cursorFile, after, "utf8");
  }

  fs.writeFileSync(
    outPath,
    collected.map((r) => `${r.cursor}\t${r.payload}\t${r.xPart}\n`).join(""),
    "utf8",
  );
  await nc.close();
  console.log(`part 2a (js): read ${collected.length} records in 2 batches of 3, saved cursor ${after}`);
}

// Part 2a (resumed on another node): load saved cursor and read remaining batches.
async function runPart2Resume() {
  const url = reqEnv("FOREIGN_URL2");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const cursorFile = reqEnv("FOREIGN_CURSOR_FILE");
  const outPath = reqEnv("FOREIGN_READ_OUT");

  const nc = await wsconnect({
    servers: [url],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: false,
  });

  let after = fs.readFileSync(cursorFile, "utf8").trim();
  assert(after.length > 0, "empty saved cursor");

  const collected = [];
  let batches = 0;
  while (true) {
    const { items, eob } = await readVerifiedBatch(
      nc,
      queue,
      { after, batch: 3, max_bytes: 512 * 1024 },
      5000,
    );
    batches += 1;
    if (items.length === 0) {
      assert.equal(eob.batchCount, 0);
      break;
    }
    for (const item of items) {
      assert.equal(item.type, "record");
      collected.push(item);
    }
    after = eob.nextAfter;
    fs.writeFileSync(cursorFile, after, "utf8");
  }

  fs.appendFileSync(
    outPath,
    collected.map((r) => `${r.cursor}\t${r.payload}\t${r.xPart}\n`).join(""),
    "utf8",
  );
  await nc.close();
  console.log(
    `part 2a-resume (js): resumed after break on node 2, read ${collected.length} more records across ${batches} batch(es)`,
  );
}

// Part 2b: read through a fault proxy that drops the first 204 EOB after delivering
// all 5 record HMSGs. Verify the partial batch is discarded, cursor stays unchanged,
// and retrying from the saved cursor delivers all 5 records cleanly.
async function runPart2DropEob() {
  const proxyUrl = reqEnv("FOREIGN_PROXY_URL");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const startCursor = fs.readFileSync(reqEnv("FOREIGN_EOB_START_FILE"), "utf8").trim();
  const outPath = reqEnv("FOREIGN_EOB_OUT");

  const nc = await wsconnect({
    servers: [proxyUrl],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: true,
    reconnectTimeWait: 100,
    maxReconnectAttempts: 20,
    ignoreClusterUpdates: true,
  });

  const reconnected = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("proxy reconnect timeout")), 10_000);
    (async () => {
      for await (const s of nc.status()) {
        if (s.type === "reconnect") {
          clearTimeout(timer);
          resolve();
          return;
        }
      }
    })();
  });

  let savedCursor = startCursor;
  let discarded = 0;
  try {
    await readVerifiedBatch(
      nc,
      queue,
      { after: savedCursor, batch: 5, max_bytes: 512 * 1024 },
      2500,
    );
    throw new Error("expected first batch through drop-EOB proxy to fail without 204 EOB");
  } catch (err) {
    assert.equal(
      err.code,
      "MISSING_EOB",
      `expected MISSING_EOB, got ${err.code}: ${err.message}`,
    );
    assert(
      err.partialCount > 0,
      `expected partial records to arrive before EOB drop, got ${err.partialCount}`,
    );
    discarded = err.partialCount;
  }

  assert.equal(savedCursor, startCursor);
  await reconnected;

  const { items, eob } = await readVerifiedBatch(
    nc,
    queue,
    { after: savedCursor, batch: 5, max_bytes: 512 * 1024 },
    5000,
  );
  assert.equal(items.length, 5, `expected 5 records on retry, got ${items.length}`);
  assert.equal(eob.batchCount, 5);
  savedCursor = eob.nextAfter;

  fs.writeFileSync(
    outPath,
    items.map((r) => `${r.cursor}\t${r.payload}\t${r.xPart}\n`).join(""),
    "utf8",
  );
  await nc.close();
  console.log(
    `part 2b (js): discarded ${discarded} unverified record(s) when 204 EOB dropped, retried from saved cursor and verified ${items.length} records`,
  );
}

// Part 2c: read a queue whose old records were trimmed past `FOREIGN_AFTER_CURSOR`,
// verifying an explicit `Autobus-Gap: trimmed` followed by surviving records.
async function runPart2Trim() {
  const url = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const afterCursor = reqEnv("FOREIGN_AFTER_CURSOR");
  const outPath = reqEnv("FOREIGN_TRIM_OUT");

  const nc = await wsconnect({
    servers: [url],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: false,
  });

  const { items, eob } = await readVerifiedBatch(
    nc,
    queue,
    { after: afterCursor, batch: 20, max_bytes: 512 * 1024 },
    5000,
  );
  assert(items.length >= 3, `expected trimmed gap + 2 surviving records, got ${JSON.stringify(items)}`);
  assert.equal(items[0].type, "gap", `expected leading trimmed gap, got ${JSON.stringify(items[0])}`);
  assert.equal(items[0].gap, "trimmed");
  assert(items[0].nextAfter && items[0].nextAfter.length > 0, "trimmed gap missing Autobus-Next-After");
  assert.equal(eob.batchCount, items.length);

  const lines = items.map((item) => {
    if (item.type === "gap") {
      return `gap\t${item.gap}\t${item.nextAfter}`;
    }
    return `record\t${item.cursor}\t${item.payload}`;
  });
  fs.writeFileSync(outPath, `${lines.join("\n")}\n`, "utf8");
  await nc.close();
  console.log(
    `part 2c (js): received trimmed gap (next_after=${items[0].nextAfter}) + ${items.length - 1} surviving records`,
  );
}

// Part 3a: token auth rejected, read-only key refused on publish (with and without
// reply) and on non-inbox SUB while staying open and still reading.
async function runPart3Ro() {
  const url1 = reqEnv("FOREIGN_URL1");
  const roSeed = reqEnv("FOREIGN_RO_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");

  // Token auth (no NKey) must be rejected with Authorization Violation.
  let tokenRejected = false;
  try {
    const ncBad = await wsconnect({
      servers: [url1],
      authenticator: tokenAuthenticator("not-a-valid-token"),
      reconnect: false,
    });
    await ncBad.close();
  } catch (err) {
    assert(
      String(err.message || err).includes("AUTHORIZATION_VIOLATION") ||
        String(err.message || err).includes("Authorization Violation"),
      `unexpected error for token auth: ${err}`,
    );
    tokenRejected = true;
  }
  assert(tokenRejected, "expected token auth to be rejected");

  const nc = await wsconnect({
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(roSeed)),
    reconnect: false,
  });

  const errors = [];
  (async () => {
    for await (const s of nc.status()) {
      if (s.type === "error") {
        errors.push(String(s.error || s));
      }
    }
  })().catch(() => {});

  // Publish with reply -> 403 JSON error envelope.
  const reqReply = await nc.request(queue, enc.encode("ro-nope"), { timeout: 3000 });
  const env = JSON.parse(dec.decode(reqReply.data));
  assert.equal(env.error?.code, 403, `expected 403 reply, got ${JSON.stringify(env)}`);
  assert.equal(env.error?.reason, "permission_denied");

  // JetStream publish with RO key -> JetStreamApiError (status=403, code=err_code 40006).
  const js = jetstream(nc);
  let js403 = false;
  try {
    await js.publish(queue, enc.encode("ro-js-nope"));
  } catch (err) {
    assert.equal(err.status, 403, `expected JS status 403, got status=${err.status} code=${err.code}`);
    assert.equal(err.code, 40006, `expected JS err_code 40006, got ${err.code}`);
    js403 = true;
  }
  assert(js403, "expected JetStream 403 on read-only publish");

  // Non-inbox subscription -> non-fatal Permissions Violation, socket stays open.
  const badSub = nc.subscribe(queue);
  await nc.flush();
  let subDenied = false;
  try {
    for await (const _m of badSub) {
      break;
    }
  } catch (err) {
    assert(
      String(err.message || err).includes("PERMISSIONS_VIOLATION") ||
        String(err.message || err).includes("Permissions Violation"),
      `unexpected sub error: ${err}`,
    );
    subDenied = true;
  }
  assert(subDenied, "expected non-fatal subscription permission violation");

  // Publish without reply -> non-fatal Permissions Violation, socket stays open.
  nc.publish(queue, enc.encode("ro-noreply"));
  await nc.flush();
  assert.equal(nc.isClosed(), false, "RO connection must stay open after non-fatal -ERR");

  // Same connection can still read after both non-fatal -ERR responses.
  const { items } = await readVerifiedBatch(nc, queue, { batch: 10, max_bytes: 512 * 1024 }, 5000);
  assert(items.length >= 1, `expected >= 1 seed record readable by RO key, got ${items.length}`);
  assert.equal(items[0].payload, "ref-seed-1");

  await nc.close();
  console.log(
    `part 3a (js): token auth refused, RO key got 403 (raw+JS), kept socket open on pub/sub -ERR, and read ${items.length} record(s)`,
  );
}

// Part 3b: a key that is revoked while connected loses its live connection and
// cannot reconnect to any node.
async function runPart3Revoke() {
  const url1 = reqEnv("FOREIGN_URL1");
  const url2 = reqEnv("FOREIGN_URL2");
  const revSeed = reqEnv("FOREIGN_REV_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const eventsPath = reqEnv("FOREIGN_EVENTS");

  const nc = await wsconnect({
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(revSeed)),
    reconnect: false,
  });

  const before = await nc.request(queue, enc.encode("rev-before"), { timeout: 3000 });
  const beforeAck = JSON.parse(dec.decode(before.data));
  assert(beforeAck.cursor && !beforeAck.error, `expected publish before revoke to succeed: ${before.data}`);

  const closedPromise = nc.closed();
  appendLine(eventsPath, "rev_connected");

  const startMs = Date.now();
  const closedWithin = await Promise.race([
    closedPromise.then(() => ({ closed: true, ms: Date.now() - startMs })),
    sleep(10_000).then(() => ({ closed: false, ms: Date.now() - startMs })),
  ]);
  assert(
    closedWithin.closed,
    `live connection was not closed within 10s after key revocation`,
  );

  // Fresh connections with the revoked key must be refused on both node 1 and node 2.
  for (const target of [url1, url2]) {
    let refused = false;
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      try {
        const again = await wsconnect({
          servers: [target],
          authenticator: nkeyAuthenticator(enc.encode(revSeed)),
          reconnect: false,
        });
        await again.close();
        await sleep(100);
      } catch (err) {
        assert(
          String(err.message || err).includes("AUTHORIZATION_VIOLATION") ||
            String(err.message || err).includes("Authorization Violation"),
          `unexpected reconnect error on ${target} after revoke: ${err}`,
        );
        refused = true;
        break;
      }
    }
    assert(refused, `revoked key was not refused on ${target}`);
  }

  console.log(
    `part 3b (js): active socket closed ${closedWithin.ms}ms after key revoke; reconnect refused on nodes 1 and 2`,
  );
}

// Part 3c: bad conditions, reserved headers, unknown/reserved subjects, and
// stripping of valid request-only condition headers.
async function runPart3Conditions() {
  const url1 = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");

  const nc = await wsconnect({
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: false,
  });

  const infoMsg = await nc.request(`$AB.API.PUB.INFO.${queue}`, Empty, { timeout: 3000 });
  const pubInfo = JSON.parse(dec.decode(infoMsg.data));
  assert(pubInfo.generation && pubInfo.dedup_window_ms > 0, `bad pub info: ${infoMsg.data}`);

  // Wrong Autobus-Expected-Generation -> 409 / 40001 generation_changed.
  const wrongGen = createHeaders();
  wrongGen.set("Autobus-Expected-Generation", "00000000000000000000000000000000");
  const wrongGenReply = await nc.request(queue, enc.encode("bad-gen"), {
    headers: wrongGen,
    timeout: 3000,
  });
  const wrongGenEnv = JSON.parse(dec.decode(wrongGenReply.data));
  assert.equal(wrongGenEnv.error?.code, 409, `expected 409 for wrong gen, got ${JSON.stringify(wrongGenEnv)}`);
  assert.equal(wrongGenEnv.error?.err_code, 40001);
  assert.equal(wrongGenEnv.error?.reason, "generation_changed");
  assert(
    String(wrongGenEnv.error?.description || "").includes(pubInfo.generation),
    `expected active generation in description: ${JSON.stringify(wrongGenEnv)}`,
  );

  // Autobus-Min-Dedup-Ms above effective window -> 409 / 40002 dedup_window_too_short.
  const badMin = createHeaders();
  badMin.set("Autobus-Min-Dedup-Ms", String(pubInfo.dedup_window_ms + 60_000));
  const badMinReply = await nc.request(queue, enc.encode("bad-min-dedup"), {
    headers: badMin,
    timeout: 3000,
  });
  const badMinEnv = JSON.parse(dec.decode(badMinReply.data));
  assert.equal(badMinEnv.error?.code, 409, `expected 409 for min dedup, got ${JSON.stringify(badMinEnv)}`);
  assert.equal(badMinEnv.error?.err_code, 40002);
  assert.equal(badMinEnv.error?.reason, "dedup_window_too_short");
  assert(
    String(badMinEnv.error?.description || "").includes(String(pubInfo.dedup_window_ms)),
    `expected effective window in description: ${JSON.stringify(badMinEnv)}`,
  );

  // Unsupported Nats-Expected-* -> 400 unsupported_condition.
  const unsup = createHeaders();
  unsup.set("Nats-Expected-Stream", "other");
  const unsupReply = await nc.request(queue, enc.encode("bad-expected"), {
    headers: unsup,
    timeout: 3000,
  });
  const unsupEnv = JSON.parse(dec.decode(unsupReply.data));
  assert.equal(unsupEnv.error?.code, 400, `expected 400 for Nats-Expected-*, got ${JSON.stringify(unsupEnv)}`);
  assert.equal(unsupEnv.error?.reason, "unsupported_condition");

  // Reserved headers (case-insensitive) -> 400 invalid_headers.
  for (const [hdrName, hdrVal] of [
    ["Autobus-Cursor", "fake"],
    ["Nats-Subject", "fake"],
    ["status", "200"],
  ]) {
    const h = createHeaders();
    h.set(hdrName, hdrVal);
    const r = await nc.request(queue, enc.encode("bad-hdr"), { headers: h, timeout: 3000 });
    const e = JSON.parse(dec.decode(r.data));
    assert.equal(e.error?.code, 400, `expected 400 for reserved header ${hdrName}, got ${JSON.stringify(e)}`);
  }

  // Stock JetStream API probe ($JS.API.INFO) -> 403; unknown $AB.API.* -> 501.
  const jsProbe = await nc.request("$JS.API.INFO", Empty, { timeout: 3000 });
  const jsProbeEnv = JSON.parse(dec.decode(jsProbe.data));
  assert.equal(jsProbeEnv.error?.code, 403, `expected 403 for $JS.API.INFO, got ${JSON.stringify(jsProbeEnv)}`);
  assert.equal(jsProbeEnv.error?.reason, "permission_denied");

  const abUnknown = await nc.request("$AB.API.NO_SUCH_ENDPOINT", Empty, { timeout: 3000 });
  const abUnknownEnv = JSON.parse(dec.decode(abUnknown.data));
  assert.equal(abUnknownEnv.error?.code, 501, `expected 501 for unknown $AB.API, got ${JSON.stringify(abUnknownEnv)}`);

  // Matching conditions + user header succeed, and request-only headers are stripped on readback.
  const good = createHeaders();
  good.set("Autobus-Expected-Generation", pubInfo.generation);
  good.set("Autobus-Min-Dedup-Ms", "1000");
  good.set("X-Keep", "kept-value");
  const goodReply = await nc.request(queue, enc.encode("good-cond"), {
    headers: good,
    timeout: 3000,
  });
  const goodAck = JSON.parse(dec.decode(goodReply.data));
  assert(goodAck.cursor && !goodAck.error, `valid condition publish failed: ${goodReply.data}`);

  // Read back until the just-published cursor is visible (Guarantee 3: trailing commit).
  let found = null;
  let after = null;
  const readDeadline = Date.now() + 5000;
  while (found === null && Date.now() < readDeadline) {
    const req = { batch: 20, max_bytes: 512 * 1024, wait_ms: 1000 };
    if (after !== null) req.after = after;
    const { items, eob } = await readVerifiedBatch(nc, queue, req, 5000);
    found = items.find((item) => item.type === "record" && item.cursor === goodAck.cursor) || null;
    after = eob.nextAfter;
  }
  assert(found, `could not find published record ${goodAck.cursor}`);
  assert.equal(found.headers.get("X-Keep"), "kept-value");
  assert.equal(found.headers.get("Autobus-Expected-Generation"), "");
  assert.equal(found.headers.get("Autobus-Min-Dedup-Ms"), "");

  await nc.close();
  console.log(
    "part 3c (js): wrong generation (409), min dedup (409), Nats-Expected-* (400), reserved headers (400), $JS.API.INFO (403), unknown $AB.API (501), and valid condition stripping verified",
  );
}

// Part 3d: a shard without its nodes (node 3 stopped at R=3 -> 503/10008 on
// publish while committed reads still succeed).
async function runPart3NoNodes() {
  const url1 = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");

  const nc = await wsconnect({
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: false,
  });

  // Raw request publish -> 503/10008 retryable.
  const reply = await nc.request(queue, enc.encode("no-nodes"), { timeout: 5000 });
  const env = JSON.parse(dec.decode(reply.data));
  assert.equal(env.error?.code, 503, `expected 503 without enough storage nodes, got ${JSON.stringify(env)}`);
  assert.equal(env.error?.err_code, 10008, `expected err_code 10008, got ${JSON.stringify(env)}`);
  assert.equal(env.error?.retryable, true, `expected retryable=true, got ${JSON.stringify(env)}`);

  // JetStream publish -> throws JetStreamApiError with status 503 and code (err_code) 10008.
  const js = jetstream(nc);
  let js10008 = false;
  try {
    await js.publish(queue, enc.encode("no-nodes-js"));
  } catch (err) {
    assert.equal(err.status, 503, `expected JS status 503, got status=${err.status} code=${err.code}`);
    assert.equal(err.code, 10008, `expected JS err_code 10008, got ${err.code}`);
    js10008 = true;
  }
  assert(js10008, "expected JetStreamApiError 10008 while shard lacks nodes");

  // Committed history is still readable while node 3 is down.
  const { items } = await readVerifiedBatch(nc, queue, { batch: 20, max_bytes: 512 * 1024 }, 5000);
  assert(items.length >= 1, `expected committed records still readable, got ${items.length}`);

  await nc.close();
  console.log(
    `part 3d (js): shard without nodes returned 503/10008 (${env.error.reason}) on raw+JS publish while reads still returned ${items.length} record(s)`,
  );
}

// Raw WebSocket check that the server itself rejects `max_payload + 1` with
// `-ERR 'Maximum Payload Violation'` and closes the connection when a client
// bypasses client-side payload checks.
async function rawOverPayloadServerCheck(url, seedStr, queue, overLen) {
  const kp = nkeys.fromSeed(enc.encode(seedStr));
  const pubKey = kp.getPublicKey();

  return await new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    ws.binaryType = "arraybuffer";
    let stage = "wait_info";
    let buf = "";
    let sawMaxPayloadErr = false;
    const timer = setTimeout(() => {
      try {
        ws.close();
      } catch {
        // Ignore.
      }
      reject(new Error(`raw max_payload+1 test timed out in stage=${stage}, buf=${JSON.stringify(buf)}`));
    }, 5000);

    ws.onerror = (ev) => {
      clearTimeout(timer);
      if (sawMaxPayloadErr) {
        resolve();
      } else {
        reject(new Error(`raw WS error in stage=${stage}: ${ev.message || ev}`));
      }
    };

    ws.onmessage = (ev) => {
      const chunk = dec.decode(new Uint8Array(ev.data));
      buf += chunk;
      if (stage === "wait_info") {
        const crlf = buf.indexOf("\r\n");
        if (crlf === -1) return;
        const line = buf.slice(0, crlf);
        buf = buf.slice(crlf + 2);
        assert(line.startsWith("INFO "), `expected INFO, got ${line}`);
        const info = JSON.parse(line.slice(5));
        const sigBytes = kp.sign(enc.encode(info.nonce));
        const sig = Buffer.from(sigBytes).toString("base64url");
        const connect = JSON.stringify({
          verbose: false,
          pedantic: false,
          headers: true,
          protocol: 1,
          nkey: pubKey,
          sig,
        });
        ws.send(enc.encode(`CONNECT ${connect}\r\nPING\r\n`));
        stage = "wait_pong";
      }
      if (stage === "wait_pong" && buf.includes("PONG\r\n")) {
        buf = buf.replace("PONG\r\n", "");
        // Send the PUB control line declaring max_payload + 1 bytes; the server
        // parser rejects immediately on the control line with Maximum Payload Violation.
        ws.send(enc.encode(`PUB ${queue} _INBOX.over ${overLen}\r\n`));
        stage = "wait_err";
      }
      if (stage === "wait_err" && buf.includes("-ERR")) {
        if (buf.includes("Maximum Payload Violation")) {
          sawMaxPayloadErr = true;
        }
      }
    };

    ws.onclose = () => {
      clearTimeout(timer);
      if (sawMaxPayloadErr) {
        resolve();
      } else {
        reject(new Error(`raw WS closed without Maximum Payload Violation (stage=${stage}, buf=${JSON.stringify(buf)})`));
      }
    };
  });
}

// Part 4: exact max_payload published and read back; max_payload + 1 refused
// both client-side and server-side.
async function runPart4() {
  const url1 = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const outPath = reqEnv("FOREIGN_SIZE_OUT");

  const nc = await wsconnect({
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: false,
  });

  const maxPayload = nc.info?.max_payload;
  assert.equal(maxPayload, 1024 * 1024, `expected max_payload=1048576, got ${maxPayload}`);

  const exactBuf = new Uint8Array(maxPayload);
  for (let i = 0; i < exactBuf.length; i++) {
    exactBuf[i] = (i * 31 + 7) & 0xff;
  }
  const expectedSha = sha256Hex(exactBuf);

  // Publish exact max_payload via PUB (no headers so payload alone is 1 MiB).
  const pubReply = await nc.request(queue, exactBuf, { timeout: 10_000 });
  const ack = JSON.parse(dec.decode(pubReply.data));
  assert(ack.cursor && !ack.error, `exact max_payload publish failed: ${dec.decode(pubReply.data)}`);

  // Reading with max_bytes == max_payload must return 413 too_large (delivery headers push HMSG > 1 MiB).
  // Pass wait_ms so a non-sequencer ingress waits for trailing commit visibility.
  let sawTooLarge = false;
  let requiredBytes = 0;
  try {
    await readVerifiedBatch(nc, queue, { batch: 2, max_bytes: maxPayload, wait_ms: 3000 }, 10_000);
  } catch (err) {
    assert.equal(err.code, "API_ERROR", `expected API_ERROR for 1 MiB max_bytes, got ${err}`);
    assert.equal(err.apiError?.code, 413, `expected 413 too_large, got ${JSON.stringify(err.apiError)}`);
    assert.equal(err.apiError?.reason, "too_large");
    requiredBytes = err.apiError?.required_bytes || 0;
    assert(requiredBytes > maxPayload, `expected required_bytes > ${maxPayload}, got ${requiredBytes}`);
    sawTooLarge = true;
  }
  assert(sawTooLarge, "expected 413 too_large when reading 1 MiB record with max_bytes=1 MiB");

  // Reading with max_bytes = 2 MiB must return the exact 1 MiB record intact.
  const { items, eob } = await readVerifiedBatch(
    nc,
    queue,
    { batch: 2, max_bytes: 2 * 1024 * 1024, wait_ms: 3000 },
    10_000,
  );
  assert.equal(items.length, 1, `expected 1 record, got ${items.length}`);
  assert.equal(eob.batchCount, 1);
  assert.equal(items[0].cursor, ack.cursor);
  assert.equal(items[0].raw.length, maxPayload, `readback length ${items[0].raw.length} != ${maxPayload}`);
  assert.equal(sha256Hex(items[0].raw), expectedSha, "readback SHA-256 mismatch for 1 MiB record");

  // One byte more: nats.js client-side enforcement keeps connection open.
  const overBuf = new Uint8Array(maxPayload + 1);
  let clientRejected = false;
  try {
    await nc.request(queue, overBuf, { timeout: 5000 });
  } catch (err) {
    assert(
      String(err.code || err.message || err).toLowerCase().includes("max_payload"),
      `unexpected error for max_payload+1: ${err}`,
    );
    clientRejected = true;
  }
  assert(clientRejected, "expected nats.js to reject max_payload + 1");
  assert.equal(nc.isClosed(), false, "connection should remain open after client-side MAX_PAYLOAD rejection");
  await nc.flush();
  await nc.close();

  // Server-side check: bypassing nats.js with a raw WS PUB of max_payload + 1
  // must get `-ERR 'Maximum Payload Violation'` and close.
  await rawOverPayloadServerCheck(url1, rwSeed, queue, maxPayload + 1);

  fs.writeFileSync(outPath, `${ack.cursor}\t${maxPayload}\t${expectedSha}\n`, "utf8");
  console.log(
    `part 4 (js): exact ${maxPayload}B published & read back (sha256=${expectedSha.slice(0, 12)}, 1MiB read got 413 required=${requiredBytes}); ${maxPayload + 1}B rejected client-side and server-side`,
  );
}

// Part 5a: wss:// without trusting the private CA must fail TLS verification.
async function runPart5Untrusted() {
  const url1 = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");

  let failed = false;
  let errText = "";
  try {
    const nc = await wsconnect({
      servers: [url1],
      authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
      reconnect: false,
      timeout: 3000,
    });
    await nc.close();
  } catch (err) {
    failed = true;
    errText = String(err.message || err);
  }
  assert(failed, `expected wss:// connection without private CA to fail against ${url1}`);
  console.log(`part 5a (js): untrusted wss:// rejected (${errText})`);
}

// Part 5b: wss:// through TLS proxies with NODE_EXTRA_CA_CERTS, connected ONLY
// to node 1's proxy, discovering nodes 2 and 3 from INFO.connect_urls and
// failing over when node 1 stops.
async function runPart5Tls() {
  const url1 = reqEnv("FOREIGN_URL1");
  const rwSeed = reqEnv("FOREIGN_RW_SEED");
  const queue = reqEnv("FOREIGN_QUEUE");
  const eventsPath = reqEnv("FOREIGN_EVENTS");
  const goFile = reqEnv("FOREIGN_GO_FILE");
  const outPath = reqEnv("FOREIGN_READ_OUT");

  const nc = await wsconnect({
    servers: [url1],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    wssOnly: true,
    reconnect: true,
    reconnectTimeWait: 100,
    maxReconnectAttempts: -1,
    pingInterval: 5000,
    maxPingOut: 2,
  });

  assert(nc.info && Array.isArray(nc.info.connect_urls), "missing INFO.connect_urls over wss://");
  const discoveredCount = nc.info.connect_urls.length;
  assert(
    discoveredCount >= 3,
    `expected >= 3 connect_urls over wss://, got ${JSON.stringify(nc.info.connect_urls)}`,
  );

  const reconnects = { tls: 0 };
  attachReconnectWatcher(nc, "tls", eventsPath, reconnects);
  appendLine(eventsPath, `connected:tls:${serverLabel(nc, null)}`);

  const acked = [];
  const publishOne = async (i) => {
    const msgId = `tls-${i}`;
    const payload = `tls-msg-${i}`;
    const h = createHeaders();
    h.set("Nats-Msg-Id", msgId);
    const reply = await nc.request(queue, enc.encode(payload), { headers: h, timeout: 5000 });
    const ack = JSON.parse(dec.decode(reply.data));
    assert(ack.cursor && !ack.error, `wss publish ${msgId} failed: ${dec.decode(reply.data)}`);
    acked.push({ cursor: ack.cursor, msgId, payload });
  };

  const readAllCount = async (want) => {
    let items = [];
    let after = null;
    const deadline = Date.now() + 8000;
    while (items.length < want && Date.now() < deadline) {
      const req = { batch: 20, max_bytes: 512 * 1024, wait_ms: 1000 };
      if (after !== null) req.after = after;
      const batch = await readVerifiedBatch(nc, queue, req, 5000);
      items = items.concat(batch.items);
      after = batch.eob.nextAfter;
    }
    return items;
  };

  for (let i = 1; i <= 3; i++) {
    await publishOne(i);
  }
  const initialItems = await readAllCount(3);
  assert.equal(initialItems.length, 3, `expected 3 initial records over wss://, got ${initialItems.length}`);

  appendLine(eventsPath, "tls_ready");

  // Wait for node 1 to stop and for nats.js to fail over over wss:// to node 2 or 3.
  const failoverDeadline = Date.now() + 20_000;
  while (reconnects.tls < 1) {
    if (Date.now() > failoverDeadline) {
      throw new Error(
        `nats.js did not reconnect over wss:// via INFO.connect_urls (${JSON.stringify(nc.info.connect_urls)}) within 20s`,
      );
    }
    await sleep(100);
  }

  // Verify reading works on the surviving node over wss:// while node 1 is still down.
  const whileDown = await readAllCount(3);
  assert.equal(whileDown.length, 3, "expected 3 records readable over wss:// on surviving node");
  appendLine(eventsPath, "tls_read_while_down");

  // Wait for script to bring node 1 back and signal go.
  const goDeadline = Date.now() + 45_000;
  while (!fs.existsSync(goFile)) {
    if (Date.now() > goDeadline) {
      throw new Error("timed out waiting for cluster recovery go signal in part 5");
    }
    await sleep(100);
  }

  for (let i = 4; i <= 6; i++) {
    await publishOne(i);
  }

  // Also check JetStream publish helper over wss://.
  const js = jetstream(nc);
  const jsAck = await js.publish(queue, enc.encode("tls-msg-7"), { msgID: "tls-7" });
  assert.equal(jsAck.duplicate, false);
  assert(jsAck.seq > 0);

  const finalItems = await readAllCount(7);
  assert.equal(finalItems.length, 7, `expected 7 records over wss://, got ${finalItems.length}`);

  fs.writeFileSync(
    outPath,
    finalItems.map((r) => `${r.cursor}\t${r.msgId}\t${r.payload}\n`).join(""),
    "utf8",
  );
  await nc.close();
  console.log(
    `part 5b (js): connected over wss:// to node 1 only, discovered ${discoveredCount} connect_urls, failed over (reconnects=${reconnects.tls}), read while down, and verified 7 records`,
  );
}

async function main() {
  const part = process.argv[2];
  switch (part) {
    case "1":
      await runPart1();
      break;
    case "2-pieces":
      await runPart2Pieces();
      break;
    case "2-resume":
      await runPart2Resume();
      break;
    case "2-drop-eob":
      await runPart2DropEob();
      break;
    case "2-trim":
      await runPart2Trim();
      break;
    case "3-ro":
      await runPart3Ro();
      break;
    case "3-revoke":
      await runPart3Revoke();
      break;
    case "3-conditions":
      await runPart3Conditions();
      break;
    case "3-no-nodes":
      await runPart3NoNodes();
      break;
    case "4":
      await runPart4();
      break;
    case "5-untrusted":
      await runPart5Untrusted();
      break;
    case "5-tls":
      await runPart5Tls();
      break;
    default:
      throw new Error(`unknown part: ${part}`);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
