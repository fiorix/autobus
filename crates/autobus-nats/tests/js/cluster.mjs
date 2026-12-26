import assert from "node:assert/strict";
import fs from "node:fs";
import {
  createInbox,
  headers as createHeaders,
  nkeyAuthenticator,
  wsconnect,
} from "@nats-io/nats-core";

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
          // Disconnect, reconnect in progress, or request timeout: retry with the same Nats-Msg-Id.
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
    const catchupDeadline = () => Date.now() + 60_000;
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
        // Disconnect or transient read refusal: keep `after` unchanged and retry on a fresh inbox.
        await sleep(150);
      }

      if (pubDone) {
        if (stopCheckDeadline === null) {
          stopCheckDeadline = catchupDeadline();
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
      // Save cursor after record 3 for the drop-EOB check.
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

  // Cursor must stay at startCursor because the unverified batch was thrown away.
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
    default:
      throw new Error(`unknown part: ${part}`);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
