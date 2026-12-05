import * as dns from "node:dns/promises";
import * as fs from "node:fs";
import hz from "hazelcast-client";
import * as sdk from "./savescum.ts";

const { Client } = hz;

const HZ_SRV_NAME = process.env.HZ_SRV_NAME ?? "_hazelcast._tcp.hazelcast.default";
const HZ_PORT_SRV_NAME = process.env.HZ_PORT_SRV_NAME ?? "_5701._tcp.hazelcast.default";
const HZ_CLUSTER_NAME = process.env.HZ_CLUSTER_NAME ?? "savescum-hz";

const KV_KEYS = ["k1", "k2", "k3", "k4", "k5"];
const COUNTER_KEY = "counter/main";
const WORKER_COUNT = 2;

let memberAddrs: string[] = ["hz1:5701", "hz2:5701", "hz3:5701"];
let nextSeq = 1;
let nextLockEpoch = 1;
let nextJobSeq = 1;
let counterMin = 0;
let counterMax = 0;
let counterInFlight = false;
let sawSplitCluster = false;

const kvModel = new Map<string, { minSeq: number; maxSeq: number }>();
const inFlightKv = new Set<string>();
const offeredJobs = new Set<string>();
const polledJobs = new Set<string>();

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs = 2500
): Promise<{ ok: true; value: T } | { ok: false; error: string }> {
  let timer: ReturnType<typeof setTimeout> | null = null;
  try {
    const value = await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("hazelcast op timeout")), timeoutMs);
      }),
    ]);
    return { ok: true, value };
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : String(err) };
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function verifyRuntimeEnvironment(): void {
  let memMax = "";
  let cpuMax = "";
  let cpuOnline = "";
  try {
    memMax = fs.readFileSync("/sys/fs/cgroup/memory.max", "utf8").trim();
  } catch {
    // ignore
  }
  try {
    cpuMax = fs.readFileSync("/sys/fs/cgroup/cpu.max", "utf8").trim();
  } catch {
    // ignore
  }
  try {
    cpuOnline = fs.readFileSync("/sys/devices/system/cpu/online", "utf8").trim();
  } catch {
    // ignore
  }
  sdk.always("hz_cgroup_v2_memory_limit_visible", /^\d+$/.test(memMax) && Number(memMax) > 0, {
    memMax,
  });
  sdk.always("hz_cgroup_v2_cpu_limit_visible", /^\d+\s+\d+$/.test(cpuMax), { cpuMax });
  sdk.always("hz_sysfs_cpu_visible", cpuOnline.length > 0, { cpuOnline });
}

async function discoverViaDnsSrv(): Promise<void> {
  const [svcSrvs, portSrvs] = await Promise.all([
    dns.resolveSrv(HZ_SRV_NAME),
    dns.resolveSrv(HZ_PORT_SRV_NAME),
  ]);
  const discovered = svcSrvs.map((r) => `${r.name.replace(/\.$/, "")}:${r.port}`).sort();
  const portDiscovered = portSrvs.map((r) => `${r.name.replace(/\.$/, "")}:${r.port}`).sort();

  sdk.always("hz_dns_srv_discovered_all_members", discovered.length === 3, {
    query: HZ_SRV_NAME,
    discovered,
  });
  sdk.always(
    "hz_dns_srv_port_consistent",
    JSON.stringify(discovered) === JSON.stringify(portDiscovered),
    { discovered, portDiscovered }
  );
  if (discovered.length > 0) {
    memberAddrs = discovered;
    sdk.reachable("hz_dns_srv_ok");
  }
}

async function fetchHealthText(addr: string, path: string, timeoutMs = 1000): Promise<string | null> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(`http://${addr}${path}`, { signal: ctrl.signal });
    if (!res.ok) return null;
    return (await res.text()).trim();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

async function waitForMulticastCluster(): Promise<void> {
  for (let attempt = 0; attempt < 240; attempt++) {
    let activeFull = 0;
    for (const addr of memberAddrs) {
      const [nodeState, sizeText] = await Promise.all([
        fetchHealthText(addr, "/hazelcast/health/node-state", 800),
        fetchHealthText(addr, "/hazelcast/health/cluster-size", 800),
      ]);
      if (
        nodeState &&
        nodeState.includes("ACTIVE") &&
        sizeText &&
        sizeText.includes("=3")
      ) {
        activeFull += 1;
      }
    }
    if (activeFull === memberAddrs.length) {
      sdk.always("hz_multicast_cluster_formed", true, { members: memberAddrs });
      sdk.reachable("hz_multicast_3_nodes_active");
      return;
    }
    await sleep(250);
  }
  throw new Error("Hazelcast 3-node IPv4 multicast cluster did not form");
}

async function main(): Promise<void> {
  verifyRuntimeEnvironment();
  await discoverViaDnsSrv();
  await waitForMulticastCluster();

  const client = await Client.newHazelcastClient({
    clusterName: HZ_CLUSTER_NAME,
    network: {
      clusterMembers: memberAddrs,
      connectionTimeout: 3000,
    },
    connectionStrategy: {
      reconnectMode: "ON",
      connectionRetry: {
        initialBackoffMillis: 200,
        maxBackoffMillis: 1500,
        multiplier: 1.5,
        clusterConnectTimeoutMillis: 60000,
      },
    },
    properties: {
      "hazelcast.client.invocation.timeout.millis": 3000,
      "hazelcast.client.heartbeat.interval": 1000,
      "hazelcast.client.heartbeat.timeout": 4000,
    },
  });

  const kvMap = await client.getMap<string, string>("kv");
  const locksMap = await client.getMap<string, string>("locks");
  const jobsQueue = await client.getQueue<string>("jobs");

  await kvMap.put(COUNTER_KEY, "0");
  sdk.reachable("hz_setup_done");
  sdk.setupComplete();

  async function opKvPut(): Promise<void> {
    const key = sdk.randomChoice(KV_KEYS);
    if (inFlightKv.has(key)) return;
    inFlightKv.add(key);
    try {
      const seq = nextSeq++;
      const prev = kvModel.get(key) ?? { minSeq: 0, maxSeq: 0 };
      kvModel.set(key, { minSeq: prev.minSeq, maxSeq: seq });
      sdk.op("hz_kv_put", { key, seq });
      const res = await withTimeout(kvMap.put(key, `v${seq}`));
      if (!res.ok) {
        sdk.sometimes("hz_kv_put_fault_err", true);
        if (/SplitBrainProtection/i.test(res.error)) {
          sdk.sometimes("hz_split_brain_protection_triggered", true);
        }
        return;
      }
      kvModel.set(key, { minSeq: seq, maxSeq: seq });
      sdk.sometimes("hz_kv_put_ok", true);
    } finally {
      inFlightKv.delete(key);
    }
  }

  async function opKvRead(): Promise<void> {
    if (kvModel.size === 0) return;
    const key = sdk.randomChoice([...kvModel.keys()]);
    if (inFlightKv.has(key)) return;
    const expected = kvModel.get(key);
    if (!expected || expected.minSeq === 0) return;

    const res = await withTimeout(kvMap.get(key));
    if (!res.ok) {
      sdk.sometimes("hz_kv_read_fault_err", true);
      return;
    }
    if (inFlightKv.has(key)) return;
    const latest = kvModel.get(key);
    if (!latest || latest.minSeq !== expected.minSeq || latest.maxSeq !== expected.maxSeq) return;

    const actual = res.value;
    const actualSeq = typeof actual === "string" && actual.startsWith("v") ? Number(actual.slice(1)) : -1;
    const inBounds =
      Number.isInteger(actualSeq) &&
      actualSeq >= expected.minSeq &&
      actualSeq <= expected.maxSeq;
    sdk.always("hz_kv_no_lost_writes", inBounds, {
      key,
      minSeq: expected.minSeq,
      maxSeq: expected.maxSeq,
      actual,
    });
    if (inBounds && actualSeq > expected.minSeq) {
      kvModel.set(key, { minSeq: actualSeq, maxSeq: expected.maxSeq });
    }
    sdk.sometimes("hz_kv_read_ok", true);
  }

  async function opCasCounter(): Promise<void> {
    if (counterInFlight) return;
    counterInFlight = true;
    try {
      const getRes = await withTimeout(kvMap.get(COUNTER_KEY));
      if (!getRes.ok || getRes.value === null || getRes.value === undefined) return;
      const cur = Number(getRes.value);
      sdk.always("hz_cas_counter_monotonic", Number.isInteger(cur) && cur >= counterMin && cur <= counterMax, {
        cur,
        counterMin,
        counterMax,
      });
      if (cur > counterMin) counterMin = cur;

      const nextVal = cur + 1;
      counterMax = Math.max(counterMax, nextVal);
      sdk.op("hz_cas_counter", { cur, nextVal });
      const repRes = await withTimeout(kvMap.replaceIfSame(COUNTER_KEY, String(cur), String(nextVal)));
      if (!repRes.ok) {
        sdk.sometimes("hz_cas_counter_fault_err", true);
        return;
      }
      if (repRes.value) {
        counterMin = Math.max(counterMin, nextVal);
        sdk.sometimes("hz_cas_counter_ok", true);
        sdk.explore("hz_counter_bucket", String(Math.min(Math.floor(counterMin / 5), 20)));
      }
    } finally {
      counterInFlight = false;
    }
  }

  async function opCasLockRace(): Promise<void> {
    const epoch = nextLockEpoch++;
    const lockKey = `lock/${epoch}`;
    sdk.op("hz_cas_lock_race", { epoch });

    const attempts = [0, 1, 2].map(async (idx) => {
      const owner = `w${idx}-e${epoch}`;
      const res = await withTimeout(locksMap.putIfAbsent(lockKey, owner));
      return { owner, res };
    });

    const results = await Promise.all(attempts);
    const winners: string[] = [];
    let sawLoser = false;
    for (const r of results) {
      if (r.res.ok) {
        if (r.res.value === null || r.res.value === undefined) {
          winners.push(r.owner);
        } else {
          sawLoser = true;
        }
      }
    }

    sdk.always("hz_cas_lock_exclusivity", winners.length <= 1, { epoch, winners });
    if (winners.length === 1) {
      sdk.sometimes("hz_cas_lock_won", true);
      if (sawLoser) sdk.sometimes("hz_cas_lock_contention", true);
      const check = await withTimeout(locksMap.get(lockKey));
      if (check.ok) {
        sdk.always("hz_cas_lock_winner_persisted", check.value === winners[0], {
          epoch,
          winner: winners[0],
          stored: check.value,
        });
      }
    }
  }

  async function opQueueOffer(): Promise<void> {
    const item = `job-${nextJobSeq++}`;
    offeredJobs.add(item);
    sdk.op("hz_queue_offer", { item });
    const res = await withTimeout(jobsQueue.offer(item));
    if (res.ok && res.value) {
      sdk.sometimes("hz_queue_offer_ok", true);
    }
  }

  async function opQueuePoll(): Promise<void> {
    const res = await withTimeout(jobsQueue.poll());
    if (!res.ok || res.value === null || res.value === undefined) return;
    const item = res.value;
    sdk.always("hz_queue_no_phantom_items", offeredJobs.has(item), { item });
    sdk.always("hz_queue_no_duplicates", !polledJobs.has(item), { item });
    polledJobs.add(item);
    sdk.sometimes("hz_queue_poll_ok", true);
  }

  async function opCheckHealth(): Promise<void> {
    const sizes: number[] = [];
    for (const addr of memberAddrs) {
      const text = await fetchHealthText(addr, "/hazelcast/health/cluster-size", 800);
      if (text) {
        const m = text.match(/=(\d+)/);
        if (m) sizes.push(Number(m[1]));
      }
    }
    if (sizes.some((s) => s < 3)) {
      sawSplitCluster = true;
      sdk.sometimes("hz_cluster_degraded_under_fault", true);
    }
    if (sawSplitCluster && sizes.length === 3 && sizes.every((s) => s === 3)) {
      sdk.sometimes("hz_multicast_cluster_healed_to_3", true);
    }
  }

  const WORKLOAD_FEATURES = [
    "kv_put",
    "kv_read",
    "cas_counter",
    "cas_lock_race",
    "queue_offer",
    "queue_poll",
  ] as const;
  type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

  async function workerLoop(enabled: Record<WorkloadFeature, boolean>): Promise<void> {
    while (true) {
      const weighted: Array<readonly [number, () => Promise<void>]> = [];
      if (enabled.kv_put) weighted.push([24, opKvPut]);
      if (enabled.kv_read) weighted.push([22, opKvRead]);
      if (enabled.cas_counter) weighted.push([18, opCasCounter]);
      if (enabled.cas_lock_race) weighted.push([14, opCasLockRace]);
      if (enabled.queue_offer) weighted.push([12, opQueueOffer]);
      if (enabled.queue_poll) weighted.push([12, opQueuePoll]);
      weighted.push([10, opCheckHealth]);

      const action = sdk.drawWeighted(weighted);
      await action();
      await sleep(sdk.randomInt(20) + 5);
    }
  }

  const prepared = await sdk.prepareWorkload();
  if (prepared.engine === "legacy") {
    sdk.explore("workload_engine", "legacy");
    const allOn = Object.fromEntries(
      WORKLOAD_FEATURES.map((f) => [f, true])
    ) as Record<WorkloadFeature, boolean>;
    await Promise.all(Array.from({ length: WORKER_COUNT }, () => workerLoop(allOn)));
  } else if (prepared.engine === "swarm") {
    sdk.explore("workload_engine", "swarm");
    const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
      minActive: 2,
      allOnProbability: 0.25,
      probabilities: { kv_put: 0.9, kv_read: 0.9 },
    });
    await Promise.all(Array.from({ length: WORKER_COUNT }, () => workerLoop(features)));
  } else {
    await sdk.runWorkload({
      prepared,
      stepCount: 600,
      initialState: () => ({ step: 0 }),
      rules: {
        kv_put: { weight: 3, apply: async (_ctx, s) => { await opKvPut(); s.step += 1; } },
        kv_read: { weight: 3, apply: async (_ctx, s) => { await opKvRead(); s.step += 1; } },
        cas_counter: { weight: 2, apply: async (_ctx, s) => { await opCasCounter(); s.step += 1; } },
        cas_lock_race: { weight: 2, apply: async (_ctx, s) => { await opCasLockRace(); s.step += 1; } },
        queue_offer: { weight: 2, apply: async (_ctx, s) => { await opQueueOffer(); s.step += 1; } },
        queue_poll: { weight: 2, apply: async (_ctx, s) => { await opQueuePoll(); s.step += 1; } },
      },
      invariants: {
        verify: {
          pauseFaults: true,
          check: async () => {
            await opCheckHealth();
            await opKvRead();
          },
        },
      },
    });
  }
}

main().catch((err) => {
  console.error("hazelcast driver fatal:", err);
  process.exit(1);
});
