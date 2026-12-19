import * as net from "node:net";
import * as sdk from "@jakubsokolowski/savescum";

const NATS_NODES = (process.env.NATS_NODES ?? "nats1:4222,nats2:4222,nats3:4222")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const NATS_HTTP_NODES = (
  process.env.NATS_HTTP_NODES ?? "http://nats1:8222,http://nats2:8222,http://nats3:8222"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const WORKER_COUNT = 3;

interface NatsReply {
  ok: boolean;
  status503?: boolean;
  headers: string;
  payload: Buffer;
  json: Record<string, unknown> | null;
}

class SimpleNatsClient {
  readonly addr: string;
  readonly host: string;
  readonly port: number;
  private sock: net.Socket | null = null;
  private buf: Buffer = Buffer.alloc(0);
  private connected = false;
  private connecting: Promise<boolean> | null = null;
  private inboxPrefix: string;
  private reqCounter = 0;
  private pending = new Map<
    string,
    { resolve: (r: NatsReply) => void; timer: ReturnType<typeof setTimeout> }
  >();
  private auth?: { user: string; pass: string };

  constructor(addr: string, id: number, auth?: { user: string; pass: string }) {
    this.addr = addr;
    const [host, portStr] = addr.split(":");
    this.host = host;
    this.port = Number(portStr ?? "4222");
    this.inboxPrefix = `_INBOX.sc${id}_${Math.floor(Math.random() * 1e9)}`;
    this.auth = auth;
  }

  private failAllPending(): void {
    for (const [k, p] of this.pending.entries()) {
      clearTimeout(p.timer);
      this.pending.delete(k);
      p.resolve({ ok: false, headers: "", payload: Buffer.alloc(0), json: null });
    }
  }

  private closeSocket(): void {
    this.connected = false;
    if (this.sock) {
      try {
        this.sock.destroy();
      } catch {
        // ignore
      }
      this.sock = null;
    }
    this.buf = Buffer.alloc(0);
    this.failAllPending();
  }

  private async ensureConnected(timeoutMs = 800): Promise<boolean> {
    if (this.connected && this.sock && !this.sock.destroyed) {
      return true;
    }
    if (this.connecting) {
      return this.connecting;
    }
    this.connecting = new Promise<boolean>((resolve) => {
      let settled = false;
      const done = (ok: boolean) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.connecting = null;
        if (!ok) this.closeSocket();
        resolve(ok);
      };
      const timer = setTimeout(() => done(false), timeoutMs);
      const sock = net.createConnection({ host: this.host, port: this.port });
      this.sock = sock;
      this.buf = Buffer.alloc(0);
      let sawInfo = false;

      sock.on("error", () => done(false));
      sock.on("close", () => {
        if (!settled) done(false);
        else this.closeSocket();
      });
      sock.on("data", (chunk: Buffer) => {
        this.buf = Buffer.concat([this.buf, chunk]);
        this.processBuffer((type) => {
          if (type === "INFO" && !sawInfo) {
            sawInfo = true;
            const connectObj: Record<string, unknown> = {
              verbose: false,
              pedantic: false,
              headers: true,
              no_responders: true,
              protocol: 1,
            };
            if (this.auth) {
              connectObj.user = this.auth.user;
              connectObj.pass = this.auth.pass;
            }
            const connectJson = JSON.stringify(connectObj);
            sock.write(`CONNECT ${connectJson}\r\nSUB ${this.inboxPrefix}.* 1\r\nPING\r\n`);
          } else if (type === "PONG" && !settled) {
            this.connected = true;
            done(true);
          }
        });
      });
    });
    return this.connecting;
  }

  private processBuffer(onControl?: (type: string) => void): void {
    while (true) {
      const crlf = this.buf.indexOf("\r\n");
      if (crlf === -1) return;
      const line = this.buf.subarray(0, crlf).toString("utf8");

      if (line.startsWith("MSG ")) {
        const parts = line.split(" ");
        const subject = parts[1];
        const totalBytes = Number(parts[parts.length - 1]);
        const frameEnd = crlf + 2 + totalBytes + 2;
        if (this.buf.length < frameEnd) return;
        const payload = Buffer.from(this.buf.subarray(crlf + 2, crlf + 2 + totalBytes));
        this.buf = this.buf.subarray(frameEnd);
        this.dispatchMessage(subject, "", payload);
      } else if (line.startsWith("HMSG ")) {
        const parts = line.split(" ");
        const subject = parts[1];
        const hdrBytes = Number(parts[parts.length - 2]);
        const totalBytes = Number(parts[parts.length - 1]);
        const frameEnd = crlf + 2 + totalBytes + 2;
        if (this.buf.length < frameEnd) return;
        const raw = this.buf.subarray(crlf + 2, crlf + 2 + totalBytes);
        const headers = raw.subarray(0, hdrBytes).toString("utf8");
        const payload = Buffer.from(raw.subarray(hdrBytes));
        this.buf = this.buf.subarray(frameEnd);
        this.dispatchMessage(subject, headers, payload);
      } else {
        this.buf = this.buf.subarray(crlf + 2);
        if (line.startsWith("PING")) {
          try {
            this.sock?.write("PONG\r\n");
          } catch {
            // ignore
          }
        } else if (line.startsWith("INFO ")) {
          onControl?.("INFO");
        } else if (line.startsWith("PONG")) {
          onControl?.("PONG");
        }
      }
    }
  }

  private dispatchMessage(subject: string, headers: string, payload: Buffer): void {
    const p = this.pending.get(subject);
    if (!p) return;
    clearTimeout(p.timer);
    this.pending.delete(subject);
    const firstHdr = headers.split("\r\n")[0] ?? "";
    if (firstHdr.includes("503")) {
      p.resolve({ ok: false, status503: true, headers, payload, json: null });
      return;
    }
    let json: Record<string, unknown> | null = null;
    if (payload.length > 0) {
      try {
        json = JSON.parse(payload.toString("utf8")) as Record<string, unknown>;
      } catch {
        json = null;
      }
    }
    p.resolve({ ok: true, headers, payload, json });
  }

  async request(
    subject: string,
    payload: string | Buffer,
    headers?: Array<[string, string]>,
    timeoutMs = 500
  ): Promise<NatsReply> {
    const ok = await this.ensureConnected(Math.min(timeoutMs, 400));
    if (!ok || !this.sock || this.sock.destroyed) {
      return { ok: false, headers: "", payload: Buffer.alloc(0), json: null };
    }
    const reply = `${this.inboxPrefix}.${++this.reqCounter}`;
    const payloadBuf = typeof payload === "string" ? Buffer.from(payload, "utf8") : payload;

    return new Promise<NatsReply>((resolve) => {
      const timer = setTimeout(() => {
        this.pending.delete(reply);
        // Close stale/half-open socket so the next call reconnects cleanly after partition/kill/power_loss
        this.closeSocket();
        resolve({ ok: false, headers: "", payload: Buffer.alloc(0), json: null });
      }, timeoutMs);
      this.pending.set(reply, { resolve, timer });

      try {
        if (headers && headers.length > 0) {
          const hdrStr =
            "NATS/1.0\r\n" + headers.map(([k, v]) => `${k}: ${v}\r\n`).join("") + "\r\n";
          const hdrBuf = Buffer.from(hdrStr, "utf8");
          const total = hdrBuf.length + payloadBuf.length;
          const cmd = Buffer.from(
            `HPUB ${subject} ${reply} ${hdrBuf.length} ${total}\r\n`,
            "utf8"
          );
          this.sock!.write(Buffer.concat([cmd, hdrBuf, payloadBuf, Buffer.from("\r\n")]));
        } else {
          const cmd = Buffer.from(`PUB ${subject} ${reply} ${payloadBuf.length}\r\n`, "utf8");
          this.sock!.write(Buffer.concat([cmd, payloadBuf, Buffer.from("\r\n")]));
        }
      } catch {
        clearTimeout(timer);
        this.pending.delete(reply);
        this.closeSocket();
        resolve({ ok: false, headers: "", payload: Buffer.alloc(0), json: null });
      }
    });
  }
}

const clients = NATS_NODES.map((addr, idx) => new SimpleNatsClient(addr, idx + 1));
const sysClients = NATS_NODES.map(
  (addr, idx) => new SimpleNatsClient(addr, 100 + idx + 1, { user: "admin", pass: "admin" })
);
function pickSysClient(): SimpleNatsClient {
  return sdk.randomChoice(sysClients);
}

async function httpJson(url: string, timeoutMs = 600): Promise<Record<string, unknown> | null> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) });
    if (res.status !== 200) return null;
    return (await res.json()) as Record<string, unknown>;
  } catch {
    return null;
  }
}

async function waitForClusterReady(): Promise<void> {
  console.log(`driver: waiting for ${NATS_NODES.length}-node NATS JetStream cluster`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    let healthy = 0;
    for (const url of NATS_HTTP_NODES) {
      const jsz = await httpJson(`${url}/jsz?streams=true`, 500);
      if (!jsz) continue;
      const meta = jsz.meta_cluster as Record<string, unknown> | undefined;
      const leader = String(meta?.leader ?? "");
      const clusterSize = Number(meta?.cluster_size ?? 0);
      if (leader.length > 0 && clusterSize >= NATS_NODES.length) {
        healthy += 1;
      }
    }
    if (healthy === NATS_HTTP_NODES.length) {
      console.log(`driver: ${NATS_NODES.length}-node JetStream cluster healthy attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for NATS JetStream cluster");
}

async function createStream(name: string, config: Record<string, unknown>): Promise<void> {
  for (let attempt = 1; attempt <= 60; attempt++) {
    const client = clients[attempt % clients.length];
    const r = await client.request(
      `$JS.API.STREAM.CREATE.${name}`,
      JSON.stringify(config),
      undefined,
      2000
    );
    if (r.ok && r.json && !r.json.error) {
      console.log(`driver: stream ${name} ready attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error(`failed to create stream ${name}`);
}

async function dumpDiag(tag: string): Promise<void> {
  for (const url of NATS_HTTP_NODES) {
    const jsz = await httpJson(`${url}/jsz?streams=true&raft=true`, 500);
    if (!jsz) {
      console.error(`DIAG_NATS[${tag}] ${url} unreachable`);
      continue;
    }
    const meta = (jsz.meta_cluster as Record<string, unknown>) ?? {};
    console.error(
      `DIAG_NATS[${tag}] ${url} meta_leader=${meta.leader} cluster_size=${meta.cluster_size} streams=${jsz.streams} msgs=${jsz.messages}`
    );
  }
}

await waitForClusterReady();
await createStream("DURABLE", {
  name: "DURABLE",
  subjects: ["durable.>"],
  storage: "file",
  num_replicas: 3,
  duplicate_window: 3600_000_000_000, // 1 hour (far larger than max clock jump)
  retention: "limits",
  discard: "old",
});
await createStream("KV_TEST", {
  name: "KV_TEST",
  subjects: ["$KV.TEST.>"],
  storage: "file",
  num_replicas: 3,
  max_msgs_per_subject: 5,
  allow_rollup_hdrs: true,
  deny_delete: true,
  retention: "limits",
  discard: "old",
});
await createStream("CHURN", {
  name: "CHURN",
  subjects: ["churn.>"],
  storage: "file",
  num_replicas: 3,
  max_bytes: 262144,
  retention: "limits",
  discard: "old",
});
await createStream("DEL_TEST", {
  name: "DEL_TEST",
  subjects: ["del.>"],
  storage: "file",
  num_replicas: 3,
  retention: "limits",
  discard: "old",
});

const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting NATS JetStream ${NATS_NODES.length}-node ${prepared.engine} workload`);

// Confirmed durable stream messages: seq -> { msgId, payload, node }
const ackedBySeq = new Map<number, { msgId: string; payload: string; node: string }>();
const ackedByMsgId = new Map<string, { seq: number; payload: string }>();
let highestAckedSeq = 0;
let pubCounter = 0;

// Clean delete-once messages in DEL_TEST
const liveDelSeqs: number[] = [];
const deletedDelSeqs = new Set<number>();

// Clean monotonic KV keys per worker
interface KvTracker {
  key: string;
  ackedSeq: number; // stream seq of last confirmed write for this subject
  ackedVer: number;
  clean: boolean;
}
let kvKeySeq = 1;
const workerKv: KvTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  key: `k_${kvKeySeq++}`,
  ackedSeq: 0,
  ackedVer: 0,
  clean: true,
}));
const allAckedKv = new Map<string, { ackedSeq: number; ackedVer: number; clean: boolean }>();

let casSlot = 1;

function pickClient(): SimpleNatsClient {
  return sdk.randomChoice(clients);
}

async function publishBarrier(minSeq: number): Promise<number | null> {
  const msgId = `barrier_${++pubCounter}_${sdk.randomU32().toString(16)}`;
  const client = pickClient();
  const r = await client.request(
    "durable.barrier",
    `barrier_${msgId}`,
    [
      ["Nats-Msg-Id", msgId],
      ["Nats-Expected-Stream", "DURABLE"],
    ],
    1500
  );
  if (r.ok && r.json && !r.json.error && typeof r.json.seq === "number") {
    const seq = r.json.seq as number;
    if (seq > highestAckedSeq) highestAckedSeq = seq;
    if (seq >= minSeq) return seq;
  }
  return null;
}

async function opDurablePublish(workerId: number): Promise<void> {
  const n = ++pubCounter;
  const msgId = `dm_${n}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const payload = `val_${n}_${msgId}_` + "x".repeat(256 + sdk.randomInt(1024));
  const client = pickClient();
  const r = await client.request(
    `durable.w${workerId}`,
    payload,
    [
      ["Nats-Msg-Id", msgId],
      ["Nats-Expected-Stream", "DURABLE"],
    ],
    1200
  );
  if (r.ok && r.json && !r.json.error && typeof r.json.seq === "number") {
    const seq = r.json.seq as number;
    const isDup = Boolean(r.json.duplicate);
    // Invariant: brand-new msgId must NEVER collide on seq with a different acked msgId
    const prev = ackedBySeq.get(seq);
    const uniqueOk = !prev || prev.msgId === msgId;
    sdk.always(
      "js_seq_monotonic_unique",
      uniqueOk,
      `seq=${seq}_new=${msgId}_prev=${prev?.msgId ?? "none"}_dup=${isDup}_node=${client.addr}`
    );
    if (!uniqueOk) {
      console.error(
        `DEFECT js_seq_monotonic_unique seq=${seq} assigned to ${msgId} after ${prev?.msgId} on ${client.addr}`
      );
      await dumpDiag(`seq_dup_${seq}`);
      await sdk.flush();
    }
    const notSpuriousDup = !isDup;
    sdk.always("js_fresh_msg_not_duplicate", notSpuriousDup, `seq=${seq}_msgId=${msgId}`);
    if (!notSpuriousDup) {
      console.error(`DEFECT js_fresh_msg_not_duplicate fresh msgId=${msgId} flagged duplicate`);
      await dumpDiag(`spurious_dup_${seq}`);
      await sdk.flush();
    }
    ackedBySeq.set(seq, { msgId, payload, node: client.addr });
    ackedByMsgId.set(msgId, { seq, payload });
    if (seq > highestAckedSeq) highestAckedSeq = seq;
    sdk.reachable("durable_pub_acked");
    sdk.explore("durable_count", String(Math.min(40, ackedBySeq.size)));
  } else {
    sdk.reachable("durable_pub_failed");
  }
}

async function opDedupRetry(): Promise<void> {
  if (ackedByMsgId.size === 0) return;
  const ids = Array.from(ackedByMsgId.keys());
  const msgId = ids[sdk.randomInt(ids.length)];
  const exp = ackedByMsgId.get(msgId)!;
  const client = pickClient();
  const r = await client.request(
    "durable.retry",
    exp.payload,
    [
      ["Nats-Msg-Id", msgId],
      ["Nats-Expected-Stream", "DURABLE"],
    ],
    1200
  );
  if (r.ok && r.json && !r.json.error && typeof r.json.seq === "number") {
    const seq = r.json.seq as number;
    const isDup = Boolean(r.json.duplicate);
    const ok = isDup && seq === exp.seq;
    sdk.always(
      "js_dedup_prevents_dup",
      ok,
      `msgId=${msgId}_expSeq=${exp.seq}_gotSeq=${seq}_dup=${isDup}_node=${client.addr}`
    );
    if (!ok) {
      console.error(
        `DEFECT js_dedup_prevents_dup msgId=${msgId} expSeq=${exp.seq} gotSeq=${seq} dup=${isDup} node=${client.addr}`
      );
      await dumpDiag(`dedup_${exp.seq}`);
      await sdk.flush();
    } else {
      sdk.reachable("dedup_verified");
    }
  }
}

async function opKvUpdate(workerId: number): Promise<void> {
  const tracker = workerKv[workerId];
  const nextVer = tracker.ackedVer + 1;
  const client = pickClient();
  const val = JSON.stringify({ key: tracker.key, ver: nextVer, w: workerId });
  const r = await client.request(
    `$KV.TEST.${tracker.key}`,
    val,
    [
      ["Nats-Expected-Last-Subject-Sequence", String(tracker.ackedSeq)],
      ["Nats-Expected-Stream", "KV_TEST"],
    ],
    1200
  );
  if (r.ok && r.json && !r.json.error && typeof r.json.seq === "number") {
    const newSeq = r.json.seq as number;
    const monotonic = newSeq > tracker.ackedSeq;
    sdk.always(
      "js_kv_seq_increases",
      monotonic,
      `key=${tracker.key}_prev=${tracker.ackedSeq}_new=${newSeq}`
    );
    if (!monotonic) {
      console.error(`DEFECT js_kv_seq_increases key=${tracker.key} prev=${tracker.ackedSeq} new=${newSeq}`);
      await dumpDiag("kv_seq");
      await sdk.flush();
    }
    tracker.ackedSeq = newSeq;
    tracker.ackedVer = nextVer;
    allAckedKv.set(tracker.key, {
      ackedSeq: newSeq,
      ackedVer: nextVer,
      clean: tracker.clean,
    });
    sdk.reachable("kv_update_acked");
    sdk.explore("kv_ver", String(Math.min(20, nextVer)));
  } else {
    const existing = allAckedKv.get(tracker.key);
    if (existing) existing.clean = false;
    workerKv[workerId] = {
      key: `k_${kvKeySeq++}`,
      ackedSeq: 0,
      ackedVer: 0,
      clean: true,
    };
    sdk.reachable("kv_update_failed");
  }
}

async function opKvCasRace(): Promise<void> {
  const slot = casSlot++;
  const subj = `$KV.TEST.cas_${slot}`;
  const c1 = pickClient();
  const c2 = pickClient();
  const [r1, r2] = await Promise.all([
    c1.request(
      subj,
      "winner_a",
      [
        ["Nats-Expected-Last-Subject-Sequence", "0"],
        ["Nats-Expected-Stream", "KV_TEST"],
      ],
      1000
    ),
    c2.request(
      subj,
      "winner_b",
      [
        ["Nats-Expected-Last-Subject-Sequence", "0"],
        ["Nats-Expected-Stream", "KV_TEST"],
      ],
      1000
    ),
  ]);
  const w1 = Boolean(r1.ok && r1.json && !r1.json.error && typeof r1.json.seq === "number");
  const w2 = Boolean(r2.ok && r2.json && !r2.json.error && typeof r2.json.seq === "number");
  const ok = !(w1 && w2);
  sdk.always(
    "js_kv_cas_mutual_exclusion",
    ok,
    `slot=${slot}_s1=${r1.json?.seq ?? "none"}_s2=${r2.json?.seq ?? "none"}`
  );
  if (!ok) {
    console.error(`DEFECT js_kv_cas_mutual_exclusion slot=${slot} both CAS publishes succeeded!`);
    await dumpDiag(`cas_${slot}`);
    await sdk.flush();
  }
  if (w1 || w2) sdk.reachable("kv_cas_winner");
}

async function opChurnWrite(): Promise<void> {
  // Large writes into bounded CHURN stream to force filestore block rotation + Raft compaction
  const client = pickClient();
  const payload = "C".repeat(8192);
  const r = await client.request("churn.blob", payload, undefined, 500);
  if (r.ok && r.json && !r.json.error) {
    sdk.reachable("churn_pub_acked");
  }
}

async function opDeleteLifecycle(): Promise<void> {
  const client = pickClient();
  const shouldDelete = liveDelSeqs.length > 0 && sdk.randomInt(2) === 0;
  if (!shouldDelete) {
    const r = await client.request("del.item", "D".repeat(512), undefined, 600);
    if (r.ok && r.json && !r.json.error && typeof r.json.seq === "number") {
      liveDelSeqs.push(r.json.seq as number);
      sdk.reachable("del_msg_created");
    }
  } else {
    const idx = sdk.randomInt(liveDelSeqs.length);
    const seq = liveDelSeqs[idx];
    liveDelSeqs.splice(idx, 1);
    const r = await client.request(
      "$JS.API.STREAM.MSG.DELETE.DEL_TEST",
      JSON.stringify({ seq, no_erase: false }),
      undefined,
      600
    );
    if (r.ok && r.json && r.json.success === true) {
      deletedDelSeqs.add(seq);
      sdk.reachable("del_msg_deleted");
    }
  }
}

async function opStepdown(): Promise<void> {
  const stream = sdk.randomChoice(["DURABLE", "KV_TEST", "DEL_TEST"]);
  const r = await pickClient().request(`$JS.API.STREAM.LEADER.STEPDOWN.${stream}`, "", undefined, 500);
  if (r.ok && r.json && r.json.success === true) {
    sdk.reachable("leader_stepdown_ok");
  }
}

let peerChurnBusy = false;

// Generic JetStream cluster membership churn: stream replica peer removal,
// replica-factor scaling (3 <-> 5), and meta-server removal + wipeRestart rejoin.
async function opPeerChurn(): Promise<void> {
  if (peerChurnBusy || NATS_NODES.length < 5) return;
  peerChurnBusy = true;
  try {
    const mode = sdk.randomInt(3);

    if (mode === 0) {
      // Remove one current non-leader replica from DURABLE or KV_TEST so JetStream moves it
      const stream = sdk.randomChoice(["DURABLE", "KV_TEST"]);
      const info = await pickClient().request(`$JS.API.STREAM.INFO.${stream}`, "", undefined, 1000);
      if (!info.ok || !info.json || info.json.error) return;
      const cluster = info.json.cluster as
        | { leader?: string; replicas?: Array<{ name?: string; current?: boolean; offline?: boolean }> }
        | undefined;
      const currentReplicas = (cluster?.replicas ?? []).filter(
        (rep) => rep.name && rep.current === true && rep.offline !== true
      );
      if (currentReplicas.length < 2) return;
      const victim = sdk.randomChoice(currentReplicas);
      const rem = await pickClient().request(
        `$JS.API.STREAM.PEER.REMOVE.${stream}`,
        JSON.stringify({ peer: victim.name }),
        undefined,
        1500
      );
      if (rem.ok && rem.json && rem.json.success === true) {
        sdk.reachable("js_stream_peer_removed");
        sdk.explore("js_peer_churn", `stream_${stream}_rm_${victim.name}`);
      }
      return;
    }

    // Query meta-cluster state across HTTP endpoints
    let metaLeader = "";
    let clusterSize = 0;
    const onlinePeers: string[] = [];
    for (let i = 0; i < NATS_HTTP_NODES.length; i++) {
      const jsz = await httpJson(`${NATS_HTTP_NODES[i]}/jsz`, 500);
      if (!jsz) continue;
      const meta = jsz.meta_cluster as
        | { leader?: string; cluster_size?: number; replicas?: Array<{ name?: string; current?: boolean }> }
        | undefined;
      if (meta && String(meta.leader ?? "").length > 0) {
        metaLeader = String(meta.leader);
        clusterSize = Math.max(clusterSize, Number(meta.cluster_size ?? 0));
      }
      const svcName = NATS_NODES[i].split(":")[0];
      onlinePeers.push(svcName);
    }

    if (!metaLeader || clusterSize < 4 || onlinePeers.length < 4) return;

    if (mode === 1 && clusterSize >= 5 && onlinePeers.length >= 5) {
      // Toggle DURABLE num_replicas between 3 and 5 (standard JetStream scaling)
      const info = await pickClient().request("$JS.API.STREAM.INFO.DURABLE", "", undefined, 1000);
      if (!info.ok || !info.json || info.json.error || !info.json.config) return;
      const cfg = { ...(info.json.config as Record<string, unknown>) };
      const curReplicas = Number(cfg.num_replicas ?? 3);
      const nextReplicas = curReplicas === 3 ? 5 : 3;
      cfg.num_replicas = nextReplicas;
      const upd = await pickClient().request(
        "$JS.API.STREAM.UPDATE.DURABLE",
        JSON.stringify(cfg),
        undefined,
        1500
      );
      if (upd.ok && upd.json && !upd.json.error) {
        sdk.reachable("js_stream_scaled");
        sdk.explore("js_peer_churn", `scale_durable_${nextReplicas}`);
      }
      return;
    }

    // mode === 2 (or fallback): remove a non-leader server from the meta-cluster and wipeRestart it clean
    const candidates = onlinePeers.filter((s) => s !== metaLeader);
    if (candidates.length < 3) return;
    const victim = sdk.randomChoice(candidates);
    const rem = await pickSysClient().request(
      "$JS.API.SERVER.REMOVE",
      JSON.stringify({ peer: victim }),
      undefined,
      1500
    );
    if (rem.ok && rem.json && rem.json.success === true) {
      sdk.reachable("js_server_removed");
      sdk.explore("js_peer_churn", `server_rm_${victim}`);
      await Bun.sleep(150);
      const wiped = await sdk.wipeRestart(victim);
      sdk.always("js_wipe_restart_ok", wiped, `service=${victim}`);
      if (wiped) {
        sdk.reachable("js_wipe_restart_ok");
        // Wait briefly for the freshly wiped node to boot & rejoin the JetStream cluster
        const httpUrl = `http://${victim}:8222`;
        for (let attempt = 0; attempt < 25; attempt++) {
          await Bun.sleep(100);
          const jsz = await httpJson(`${httpUrl}/jsz`, 400);
          const meta = jsz?.meta_cluster as { leader?: string } | undefined;
          if (meta && String(meta.leader ?? "").length > 0) {
            sdk.reachable("js_wipe_rejoined");
            break;
          }
        }
      }
    }
  } finally {
    peerChurnBusy = false;
  }
}

async function opVerify(): Promise<void> {
  const client = pickClient();

  // 1. Verify acked DURABLE messages exist & payloads are intact
  if (ackedBySeq.size > 0) {
    const seqs = Array.from(ackedBySeq.keys());
    const seq = seqs[sdk.randomInt(seqs.length)];
    const exp = ackedBySeq.get(seq)!;
    const r = await client.request(
      "$JS.API.STREAM.MSG.GET.DURABLE",
      JSON.stringify({ seq }),
      undefined,
      1200
    );
    if (r.ok && r.json) {
      const err = r.json.error as Record<string, unknown> | undefined;
      if (err && Number(err.err_code) === 10037) {
        // Confirm via quorum barrier publish so a stale partitioned leader can never trigger a false positive!
        const barrierSeq = await publishBarrier(seq);
        if (barrierSeq !== null) {
          const r2 = await pickClient().request(
            "$JS.API.STREAM.MSG.GET.DURABLE",
            JSON.stringify({ seq }),
            undefined,
            1200
          );
          const err2 = r2.json?.error as Record<string, unknown> | undefined;
          const stillMissing = Boolean(r2.ok && err2 && Number(err2.err_code) === 10037);
          sdk.always(
            "js_acked_msg_durable",
            !stillMissing,
            `seq=${seq}_barrier=${barrierSeq}_ackedOn=${exp.node}`
          );
          if (stillMissing) {
            console.error(
              `DEFECT js_acked_msg_durable seq=${seq} missing even after quorum barrier seq=${barrierSeq}!`
            );
            await dumpDiag(`lost_seq_${seq}`);
            await sdk.flush();
          }
        }
      } else if (!err && r.json.message) {
        const msg = r.json.message as Record<string, unknown>;
        const gotData = Buffer.from(String(msg.data ?? ""), "base64").toString("utf8");
        const intact = gotData === exp.payload && Number(msg.seq) === seq;
        sdk.always("js_acked_msg_durable", true);
        sdk.always("js_msg_payload_intact", intact, `seq=${seq}_len=${gotData.length}`);
        if (!intact) {
          console.error(
            `DEFECT js_msg_payload_intact seq=${seq} expLen=${exp.payload.length} gotLen=${gotData.length}`
          );
          await dumpDiag(`corrupt_seq_${seq}`);
          await sdk.flush();
        } else {
          sdk.reachable("durable_msg_verified");
        }
      }
    }
  }

  // 2. Verify clean KV keys do not vanish or roll back (quorum-confirmed on mismatch)
  if (allAckedKv.size > 0) {
    const keys = Array.from(allAckedKv.keys());
    const key = keys[sdk.randomInt(keys.length)];
    const exp = allAckedKv.get(key)!;
    const r = await client.request(
      "$JS.API.STREAM.MSG.GET.KV_TEST",
      JSON.stringify({ last_by_subj: `$KV.TEST.${key}` }),
      undefined,
      1200
    );
    if (r.ok && r.json) {
      const err = r.json.error as Record<string, unknown> | undefined;
      if (err && Number(err.err_code) === 10037) {
        // Confirm via KV barrier write to prove active quorum
        const b = await pickClient().request("$KV.TEST._barrier", "ok", undefined, 1200);
        if (b.ok && b.json && !b.json.error) {
          const r2 = await pickClient().request(
            "$JS.API.STREAM.MSG.GET.KV_TEST",
            JSON.stringify({ last_by_subj: `$KV.TEST.${key}` }),
            undefined,
            1200
          );
          const err2 = r2.json?.error as Record<string, unknown> | undefined;
          const vanished = Boolean(r2.ok && err2 && Number(err2.err_code) === 10037);
          sdk.always("js_kv_acked_durable", !vanished, `key=${key}_ackedSeq=${exp.ackedSeq}`);
          if (vanished) {
            console.error(`DEFECT js_kv_acked_durable key=${key} vanished after quorum barrier!`);
            await dumpDiag(`kv_lost_${key}`);
            await sdk.flush();
          }
        }
      } else if (!err && r.json.message) {
        const msg = r.json.message as Record<string, unknown>;
        const gotSeq = Number(msg.seq ?? 0);
        sdk.always("js_kv_acked_durable", true);
        if (exp.clean && gotSeq < exp.ackedSeq) {
          // Confirm via KV quorum barrier so stale leader cannot cause false positive
          const b = await pickClient().request("$KV.TEST._barrier", "ok", undefined, 1200);
          if (b.ok && b.json && !b.json.error) {
            const r2 = await pickClient().request(
              "$JS.API.STREAM.MSG.GET.KV_TEST",
              JSON.stringify({ last_by_subj: `$KV.TEST.${key}` }),
              undefined,
              1200
            );
            const gotSeq2 = Number((r2.json?.message as Record<string, unknown> | undefined)?.seq ?? exp.ackedSeq);
            const ok = gotSeq2 >= exp.ackedSeq;
            sdk.always(
              "js_kv_no_rollback",
              ok,
              `key=${key}_got=${gotSeq2}_exp=${exp.ackedSeq}`
            );
            if (!ok) {
              console.error(
                `DEFECT js_kv_no_rollback key=${key} rolled back got=${gotSeq2} < acked=${exp.ackedSeq}`
              );
              await dumpDiag(`kv_rollback_${key}`);
              await sdk.flush();
            }
          }
        } else if (exp.clean) {
          sdk.always("js_kv_no_rollback", true);
          sdk.reachable("kv_verified");
        }
      }
    }
  }

  // 3. Stream info check: state.last_seq never regresses on active leader (quorum-confirmed)
  const info = await client.request("$JS.API.STREAM.INFO.DURABLE", "", undefined, 1000);
  if (info.ok && info.json && !info.json.error) {
    const state = info.json.state as Record<string, unknown> | undefined;
    const cluster = info.json.cluster as Record<string, unknown> | undefined;
    const lastSeq = Number(state?.last_seq ?? 0);
    const leader = String(cluster?.leader ?? "");
    if (leader) {
      sdk.explore("stream_leader", leader);
    }
    if (highestAckedSeq > 0 && lastSeq < highestAckedSeq) {
      const prevHighest = highestAckedSeq;
      const b = await publishBarrier(1);
      if (b !== null) {
        const regressed = b <= prevHighest;
        sdk.always(
          "js_stream_last_seq_monotonic",
          !regressed,
          `barrierSeq=${b}_prevHighest=${prevHighest}_infoLast=${lastSeq}`
        );
        if (regressed) {
          console.error(
            `DEFECT js_stream_last_seq_monotonic barrierSeq=${b} <= prevHighest=${prevHighest}`
          );
          await dumpDiag("last_seq_regress");
          await sdk.flush();
        }
      }
    }
  } else if (
    info.ok &&
    info.json?.error &&
    Number((info.json.error as Record<string, unknown>).err_code) === 10059
  ) {
    // Confirm on a second client that the stream actually vanished while meta cluster has a leader
    let metaHealthy = false;
    for (const url of NATS_HTTP_NODES) {
      const jsz = await httpJson(`${url}/jsz`, 500);
      const meta = jsz?.meta_cluster as Record<string, unknown> | undefined;
      if (meta && String(meta.leader ?? "").length > 0) {
        metaHealthy = true;
        break;
      }
    }
    if (metaHealthy) {
      const info2 = await pickClient().request("$JS.API.STREAM.INFO.DURABLE", "", undefined, 1000);
      const err2 = info2.json?.error as Record<string, unknown> | undefined;
      const vanished = Boolean(info2.ok && err2 && Number(err2.err_code) === 10059);
      sdk.always("js_stream_not_lost", !vanished, `node=${client.addr}`);
      if (vanished) {
        console.error(`DEFECT js_stream_not_lost DURABLE stream vanished while meta leader exists!`);
        await dumpDiag("stream_lost");
        await sdk.flush();
      }
    }
  }
  // 4. Verify deleted DEL_TEST messages stay deleted (quorum-confirmed)
  if (deletedDelSeqs.size > 0) {
    const seqs = Array.from(deletedDelSeqs);
    const seq = seqs[sdk.randomInt(seqs.length)];
    const r = await client.request(
      "$JS.API.STREAM.MSG.GET.DEL_TEST",
      JSON.stringify({ seq }),
      undefined,
      600
    );
    if (r.ok && r.json && !r.json.error && r.json.message) {
      // Confirm via quorum barrier publish to DEL_TEST so stale leader cannot cause false positive
      const b = await pickClient().request("del.barrier", "ok", undefined, 700);
      if (b.ok && b.json && !b.json.error) {
        const r2 = await pickClient().request(
          "$JS.API.STREAM.MSG.GET.DEL_TEST",
          JSON.stringify({ seq }),
          undefined,
          600
        );
        const resurrected = Boolean(r2.ok && r2.json && !r2.json.error && r2.json.message);
        sdk.always("js_deleted_msg_stays_deleted", !resurrected, `seq=${seq}`);
        if (resurrected) {
          console.error(`DEFECT js_deleted_msg_stays_deleted DEL_TEST seq=${seq} resurrected!`);
          await dumpDiag(`del_resurrect_${seq}`);
          await sdk.flush();
        }
      }
    } else if (r.ok && (r.json?.error as Record<string, unknown> | undefined)?.err_code === 10037) {
      sdk.always("js_deleted_msg_stays_deleted", true);
    }
  }
}

const WORKLOAD_FEATURES = [
  "durable_publish",
  "dedup_retry",
  "kv_updates",
  "kv_cas_race",
  "delete_lifecycle",
  "churn_write",
  "stepdown",
  "peer_churn",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.durable_publish) weighted.push([26, () => opDurablePublish(workerId)]);
    if (enabled.dedup_retry) weighted.push([11, () => opDedupRetry()]);
    if (enabled.kv_updates) weighted.push([17, () => opKvUpdate(workerId)]);
    if (enabled.kv_cas_race) weighted.push([7, () => opKvCasRace()]);
    if (enabled.delete_lifecycle) weighted.push([7, () => opDeleteLifecycle()]);
    if (enabled.churn_write) weighted.push([8, () => opChurnWrite()]);
    if (enabled.stepdown) weighted.push([4, () => opStepdown()]);
    if (enabled.peer_churn) weighted.push([6, () => opPeerChurn()]);
    weighted.push([14, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(8) + 2);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn = Object.fromEntries(
    WORKLOAD_FEATURES.map((f) => [f, true])
  ) as Record<WorkloadFeature, boolean>;
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
    probabilities: { durable_publish: 0.7 },
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      durable_publish: {
        weight: 3,
        apply: async (ctx, s) => {
          await opDurablePublish(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      dedup_retry: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opDedupRetry();
          s.step += 1;
        },
      },
      kv_updates: {
        weight: 2,
        apply: async (ctx, s) => {
          await opKvUpdate(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      kv_cas_race: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opKvCasRace();
          s.step += 1;
        },
      },
      delete_lifecycle: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opDeleteLifecycle();
          s.step += 1;
        },
      },
      churn_write: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opChurnWrite();
          s.step += 1;
        },
      },
      stepdown: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opStepdown();
          s.step += 1;
        },
      },
      peer_churn: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opPeerChurn();
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async () => {
          await opVerify();
        },
      },
    },
  });
}
