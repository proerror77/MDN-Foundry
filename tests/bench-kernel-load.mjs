import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';

async function waitUntil(due) {
  for (;;) {
    const remaining = due - performance.now();
    if (remaining <= 0) return;
    await sleep(remaining);
  }
}

function percentiles(frequencies, n) {
  let sum = 0, p95Ms, p99Ms;
  for (const [us, count] of [...frequencies].sort((a, b) => a[0] - b[0])) {
    sum += count;
    if (sum >= Math.ceil(.95 * n)) p95Ms ??= us / 1000;
    if (sum >= Math.ceil(.99 * n)) p99Ms ??= us / 1000;
  }
  assert.equal(sum, n);
  return { p95Ms, p99Ms };
}

// A closed loop repeats the complete identical request block. Faster versions
// may finish more blocks. Preserve every observation and hash each block as
// well as the entire stream; never trim a slow block to equalize counts.
export async function runLoad({ rate, duration, count, concurrency, objects, operations,
  request, measured, emit = row => console.log(JSON.stringify(row)) }) {
  const sequence = createHash('sha256');
  const expected = new Map(), frequencies = new Map(), blocks = [], errors = [];
  let blockSha256, total = 0, served = 0;
  // Reuse a bounded buffer instead of retaining a growing array of request records.
  const raw = Array(count), service = Array(count), queue = Array(count), routes = Array(count);
  const startedAtMs = Date.now(), started = performance.now(), cpu = process.cpuUsage();
  do {
    const hash = createHash('sha256');
    const blockStart = performance.now();
    let next = 0;
    await Promise.all(Array.from({length: concurrency}, async () => {
      while (next < count) {
        const i = next++;
        const operation = operations[i % operations.length], n = i % (objects - 1) + 1;
        const offset = rate ? i * 1000 / rate : null;
        const spec = JSON.stringify([i, operation, n, offset]) + '\n';
        hash.update(spec);
        sequence.update(spec);
        const due = offset === null ? null : started + offset;
        if (due !== null) await waitUntil(due);
        const begin = performance.now();
        const record = { route: 'reference' };
        try { await request(operation, n, record); }
        catch (err) {
          if (!errors.length) console.error(err);
          errors.push(total + i);
        }
        if (measured) {
          service[i] = Math.round((performance.now() - begin) * 1000);
          queue[i] = due === null ? 0 : Math.round((begin - due) * 1000);
          raw[i] = queue[i] + service[i];
          routes[i] = record.route;
          if (record.route === 'served') served++;
          const key = operation + '/' + record.route;
          expected.set(key, (expected.get(key) ?? 0) + 1);
          frequencies.set(raw[i], (frequencies.get(raw[i]) ?? 0) + 1);
        }
      }
    }));
    if (rate) {
      assert.equal(count, duration * rate);
      await waitUntil(started + duration * 1000);
    }
    const elapsedMs = performance.now() - blockStart;
    const digest = hash.digest('hex');
    blockSha256 ??= digest;
    assert.equal(digest, blockSha256);
    if (measured) {
      for (let i = 0; i < count; i += 10000) {
        emit({event:'latency', offset:total + i, routes:routes.slice(i, i+10000),
          microseconds:raw.slice(i, i+10000), serviceUs:service.slice(i, i+10000), queueUs:queue.slice(i, i+10000)});
      }
      const sorted = raw.slice().sort((a,b) => a-b);
      blocks.push({offset:total, requests:count, elapsedMs, sequenceSha256:digest,
        p95Ms:sorted[Math.ceil(.95 * count)-1]/1000, p99Ms:sorted[Math.ceil(.99 * count)-1]/1000});
    }
    total += count;
  } while (!rate && performance.now() - started < duration * 1000);
  const endedAtMs = Date.now(), elapsedMs = performance.now() - started;
  const nodeCpuUs = process.cpuUsage(cpu);
  return { startedAtMs, endedAtMs, elapsedMs, nodeCpuUs, nodeMaxRssKiB:process.resourceUsage().maxRSS,
    errors, requests:total, sequenceSha256:sequence.digest('hex'), blockSha256,
    ...(measured && { blocks, observedServed:served, routeCounts:Object.fromEntries(expected),
      successfulPerSecond:(total - errors.length) * 1000 / elapsedMs, ...percentiles(frequencies, total) }) };
}
