import assert from "node:assert/strict";
import {
  createInbox,
  headers as createHeaders,
  nkeyAuthenticator,
  wsconnect,
} from "@nats-io/nats-core";
import { jetstream } from "@nats-io/jetstream";

const server1 = process.env.AUTOBUS_INTEROP_URL1;
const server2 = process.env.AUTOBUS_INTEROP_URL2;
const controlUrl = process.env.AUTOBUS_INTEROP_CONTROL_URL;
const rwSeed = process.env.AUTOBUS_INTEROP_RW_SEED;
const roSeed = process.env.AUTOBUS_INTEROP_RO_SEED;
const gen1 = process.env.AUTOBUS_INTEROP_GEN1;
const gen2 = process.env.AUTOBUS_INTEROP_GEN2;

assert(server1 && server2 && controlUrl && rwSeed && roSeed && gen1 && gen2, "missing env vars");

const enc = new TextEncoder();
const dec = new TextDecoder();

async function control(action) {
  const res = await fetch(`${controlUrl}/${action}`, { method: "POST" });
  assert.equal(res.status, 200, `control ${action} failed: ${res.status}`);
}

async function readBatch(nc, queue, reqBody) {
  const inbox = createInbox();
  const sub = nc.subscribe(inbox);
  const items = [];
  let eob = null;

  nc.publish(`$AB.API.READ.${queue}`, enc.encode(JSON.stringify(reqBody)), {
    reply: inbox,
  });

  for await (const msg of sub) {
    const h = msg.headers;
    if (h && h.code === 204) {
      eob = {
        nextAfter: h.get("Autobus-Next-After"),
        batchCount: Number(h.get("Autobus-Batch-Count")),
      };
      sub.unsubscribe();
      break;
    }
    if (h && h.get("Autobus-Gap")) {
      items.push({
        type: "gap",
        gap: h.get("Autobus-Gap"),
        nextAfter: h.get("Autobus-Next-After"),
        reason: h.get("Autobus-Gap-Reason") || null,
      });
    } else if (h) {
      items.push({
        type: "record",
        subject: h.get("Nats-Subject"),
        seqText: h.get("Nats-Sequence"),
        timestamp: h.get("Nats-Time-Stamp"),
        cursor: h.get("Autobus-Cursor"),
        msgId: h.get("Nats-Msg-Id") || null,
        custom: h.get("X-Js") || null,
        data: dec.decode(msg.data),
      });
    } else {
      throw new Error(`unexpected non-HMSG in read batch: ${dec.decode(msg.data)}`);
    }
  }
  assert(eob !== null, "missing 204 EOB");
  assert.equal(eob.batchCount, items.length, "EOB count mismatch");
  return { items, eob };
}

async function main() {
  // 1. NKey login + INFO.connect_urls discovery.
  const nc = await wsconnect({
    servers: [server1],
    authenticator: nkeyAuthenticator(enc.encode(rwSeed)),
    reconnect: true,
    reconnectTimeWait: 100,
    maxReconnectAttempts: 20,
  });

  const info = nc.info;
  assert(info, "expected INFO");
  assert(
    Array.isArray(info.connect_urls) && info.connect_urls.length > 0,
    `expected connect_urls in INFO, got ${JSON.stringify(info)}`,
  );

  // 2. Multiplexed request ($AB.API.PUB.INFO) + JetStream sync & async publish.
  const pubInfoMsg = await nc.request("$AB.API.PUB.INFO.jsq", new Uint8Array(0), {
    timeout: 3000,
  });
  const pubInfo = JSON.parse(dec.decode(pubInfoMsg.data));
  assert.equal(pubInfo.generation, gen1);
  assert.equal(pubInfo.ready, true);
  assert.equal(pubInfo.id_ready, true);

  const js = jetstream(nc);
  const ack1 = await js.publish("jsq", enc.encode("sync-1"), { msgID: "js-dup-1" });
  assert.equal(ack1.duplicate, false);
  assert(ack1.stream.endsWith(`-${gen1}`), `unexpected stream ${ack1.stream}`);

  // Duplicate hit.
  const dup = await js.publish("jsq", enc.encode("sync-1"), { msgID: "js-dup-1" });
  assert.equal(dup.duplicate, true);
  assert.equal(dup.seq, ack1.seq);

  // Concurrent asynchronous publishes via JetStream.
  const asyncAcks = await Promise.all(
    [1, 2, 3, 4].map((n) => js.publish("jsq", enc.encode(`async-${n}`))),
  );
  assert.equal(asyncAcks.length, 4);
  for (let i = 1; i < asyncAcks.length; i++) {
    assert(asyncAcks[i].seq !== asyncAcks[i - 1].seq);
  }

  // 3. Nested error envelope: scripted 503/10008 and unsupported Nats-Expected-*.
  await control("script-recovery");
  let saw10008 = false;
  try {
    await js.publish("jsq", enc.encode("will-fail"));
  } catch (err) {
    const apiErr = err.api_error || err.jserror || err;
    const code = apiErr.err_code ?? err.code;
    assert.equal(code, 10008, `expected err_code 10008, got ${JSON.stringify(err)}`);
    saw10008 = true;
  }
  assert(saw10008, "expected JetStreamApiError for 10008");

  const badHdrs = createHeaders();
  badHdrs.set("Nats-Expected-Stream", "other");
  const badReply = await nc.request("jsq", enc.encode("bad-hdr"), {
    headers: badHdrs,
    timeout: 3000,
  });
  const badEnv = JSON.parse(dec.decode(badReply.data));
  assert.equal(badEnv.error.code, 400);
  assert.equal(badEnv.error.reason, "unsupported_condition");

  // 4. Both non-fatal -ERR strings keep connections open.
  const roErrors = [];
  const ncRo = await wsconnect({
    servers: [server1],
    authenticator: nkeyAuthenticator(enc.encode(roSeed)),
    reconnect: false,
  });
  (async () => {
    for await (const s of ncRo.status()) {
      roErrors.push(s);
    }
  })().catch(() => {});

  // Forbidden subscription -> Permissions Violation for Subscription, stays open.
  const badSub = ncRo.subscribe("jsq");
  await ncRo.flush();
  let subErrCaught = false;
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
    subErrCaught = true;
  }
  assert(subErrCaught, "expected permission error on forbidden SUB");

  // Unauthorized publish without reply -> Permissions Violation for Publish, stays open.
  ncRo.publish("jsq", enc.encode("unauth"));
  await ncRo.flush();
  assert.equal(ncRo.isClosed(), false, "connection must stay open after non-fatal -ERR");

  // Verify ncRo can still read after both non-fatal -ERR responses.
  const roBatch = await readBatch(ncRo, "jsq", { batch: 10 });
  assert(roBatch.items.length >= 5, `expected >= 5 records, got ${roBatch.items.length}`);
  await ncRo.close();

  // 5. Epoch 8192 offsets 1..4 (> Number.MAX_SAFE_INTEGER) across TWO generations
  //    with identical numeric sequences.
  await control("set-epoch-8192");
  const gen1Raw = [];
  for (let off = 1; off <= 4; off++) {
    const h = createHeaders();
    h.set("X-Js", `g1-${off}`);
    h.set("Nats-Msg-Id", `hi-g1-${off}`);
    const m = await nc.request("high", enc.encode(`g1-val-${off}`), {
      headers: h,
      timeout: 3000,
    });
    const text = dec.decode(m.data);
    const parsed = JSON.parse(text);
    assert.equal(parsed.cursor, `${gen1}:8192:${off}`);
    assert(parsed.stream.endsWith(`-${gen1}`));
    // Confirm raw JSON text holds exact >2^53 decimal integer even though JS Number rounds odd values.
    const exactSeq = ((8192n << 40n) | BigInt(off)).toString();
    assert(text.includes(`"seq":${exactSeq}`), `raw reply lost precision: ${text}`);
    gen1Raw.push(parsed);
  }

  await control("switch-gen2-8192");
  const gen2Raw = [];
  for (let off = 1; off <= 4; off++) {
    const m = await nc.request("high", enc.encode(`g2-val-${off}`), {
      timeout: 3000,
    });
    const text = dec.decode(m.data);
    const parsed = JSON.parse(text);
    assert.equal(parsed.cursor, `${gen2}:8192:${off}`);
    assert(parsed.stream.endsWith(`-${gen2}`));
    assert.notEqual(parsed.stream, gen1Raw[off - 1].stream);
    assert.notEqual(parsed.cursor, gen1Raw[off - 1].cursor);
    const exactSeq = ((8192n << 40n) | BigInt(off)).toString();
    assert(text.includes(`"seq":${exactSeq}`), `raw reply lost precision: ${text}`);
    gen2Raw.push(parsed);
  }

  const highBatch = await readBatch(nc, "high", { batch: 20 });
  // 4 records in gen1 + EpochEnd loss gap + cluster_recovery gap + 4 records in gen2 = 10 items.
  assert.equal(highBatch.items.length, 10, `got ${JSON.stringify(highBatch.items)}`);
  for (let off = 1; off <= 4; off++) {
    const item = highBatch.items[off - 1];
    assert.equal(item.type, "record");
    assert.equal(item.cursor, `${gen1}:8192:${off}`);
    assert.equal(item.seqText, ((8192n << 40n) | BigInt(off)).toString());
    assert.equal(item.msgId, `hi-g1-${off}`);
    assert.equal(item.custom, `g1-${off}`);
  }
  assert.equal(highBatch.items[4].type, "gap");
  assert.equal(highBatch.items[4].gap, "loss");
  assert.equal(highBatch.items[4].nextAfter, `${gen1}:8192:end`);
  assert.equal(highBatch.items[5].type, "gap");
  assert.equal(highBatch.items[5].reason, "cluster_recovery");
  assert.equal(highBatch.items[5].nextAfter, `${gen2}:0:0`);
  for (let off = 1; off <= 4; off++) {
    const item = highBatch.items[5 + off];
    assert.equal(item.type, "record");
    assert.equal(item.cursor, `${gen2}:8192:${off}`);
    assert.equal(item.seqText, ((8192n << 40n) | BigInt(off)).toString());
  }
  assert.equal(highBatch.eob.nextAfter, `${gen2}:8192:4`);

  // 6. Failover to server2 discovered via INFO.connect_urls when server1 stops.
  const reconnected = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("reconnect timeout")), 5000);
    (async () => {
      for await (const s of nc.status()) {
        if (s.type === "reconnect") {
          clearTimeout(timer);
          resolve(s);
          return;
        }
      }
    })();
  });
  await control("stop-node1");
  await reconnected;

  const afterFailover = await js.publish("failover", enc.encode("on-node-2"));
  assert.equal(afterFailover.duplicate, false);
  assert(afterFailover.seq > 0);

  // 7. Large multi-frame payload (128 KiB) spanning multiple WS/TCP segments.
  const largePayload = new Uint8Array(128 * 1024);
  for (let i = 0; i < largePayload.length; i++) {
    largePayload[i] = i & 0xff;
  }
  const largeAck = await js.publish("large", largePayload);
  assert.equal(largeAck.duplicate, false);
  const largeInbox = createInbox();
  const largeSub = nc.subscribe(largeInbox);
  nc.publish("$AB.API.READ.large", enc.encode(JSON.stringify({ batch: 2, max_bytes: 512 * 1024 })), {
    reply: largeInbox,
  });
  let receivedLarge = null;
  for await (const m of largeSub) {
    if (m.headers && m.headers.code === 204) {
      largeSub.unsubscribe();
      break;
    }
    receivedLarge = m.data;
  }
  assert(receivedLarge && receivedLarge.length === largePayload.length, "large payload size mismatch");
  for (let i = 0; i < largePayload.length; i++) {
    if (receivedLarge[i] !== largePayload[i]) {
      throw new Error(`large payload byte mismatch at ${i}`);
    }
  }

  await nc.close();
  console.log("nats.js 3.5.0 interoperability checks passed");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
