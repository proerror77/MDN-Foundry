import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { dirname, join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fixtureTransport } from './transport.js';

export type RuntimeIdentity = { id: string; image: string; startedAt: string; pid: number; address: string };
export type Role = 'scheduler' | 'executor' | 'client';
export type Launch = { pool: string; network: string; members: Record<Role, RuntimeIdentity> };
export type Dispatch = { attemptId: string; upstreamId: string };
export type StopEvidence = {
  launch: Launch;
  dispatch: Dispatch;
  connected: string[];
  exits: Record<Role, { identity: RuntimeIdentity; finishedAt: string; exitCode: number }>;
};
export type SupervisorRequest =
  | { action: 'launch' }
  | { action: 'submit'; attemptId: string; files: string[] }
  | { action: 'stop' };

const run = promisify(execFile);
async function docker(...args: string[]) {
  return (await run('docker', args, { timeout: 20_000, maxBuffer: 4 * 1024 * 1024 })).stdout.trim();
}

type Container = {
  Id: string; Image: string; RestartCount: number;
  Config: { Labels: Record<string, string> };
  Mounts: { Type: string; Destination: string; RW: boolean }[];
  State: { Running: boolean; Restarting: boolean; Paused: boolean; Pid: number; StartedAt: string;
    FinishedAt: string; Status: string; ExitCode: number };
  HostConfig: { RestartPolicy: { Name: string }; Privileged: boolean; PortBindings: Record<string, unknown> | null };
  NetworkSettings: { Networks: Record<string, { IPAddress: string }> };
};

async function container(ref: string): Promise<Container> {
  const [state] = JSON.parse(await docker('inspect', '--type', 'container', ref));
  return state;
}

export async function readRuntime(ref: string, pool: string): Promise<RuntimeIdentity> {
  const state = await container(ref);
  assert.ok(state.State.Running && state.State.Pid > 0);
  const address = state.NetworkSettings.Networks[pool]?.IPAddress;
  assert.ok(address);
  return { id: state.Id, image: state.Image, startedAt: state.State.StartedAt, pid: state.State.Pid, address };
}

const roles = ['scheduler', 'executor', 'client'] as const;
const stopOrder = ['client', 'scheduler', 'executor'] as const;
const scheduler = 'ghcr.io/apache/datafusion-ballista-scheduler@sha256:1e77b7a494f20f8f2ddfae469b9dd03076487c922fe9048c3a4a65008028420a';
const executor = 'ghcr.io/apache/datafusion-ballista-executor@sha256:d18f72d1bc3db301eeb9a69140f2dd28282a48e5bbcce8ad6235c3a4cc6b4e3e';

type Event = { Type: string; Action: string; Actor: { ID: string; Attributes: { container?: string } } };

async function supervise() {
  const { FOUNDRY_BALLISTA_FIXTURE: fixture, FOUNDRY_BALLISTA_INPUTS: inputs,
    FOUNDRY_BALLISTA_LOCAL_STOP_PROOF: enabled } = process.env;
  assert.equal(enabled, '1');
  assert.ok(fixture && /^foundry-p5-[a-z0-9]+$/.test(fixture));
  assert.ok(inputs && /^\/(private\/)?tmp\/foundry-ballista-p5\.[a-zA-Z0-9]+\/inputs$/.test(inputs));
  assert.ok(!process.env.DOCKER_HOST);
  const socket = await docker('context', 'inspect', '--format', '{{.Endpoints.docker.Host}}');
  assert.match(socket, /^unix:\/\/\//);

  const pool = fixture + '-stop';
  const stopInputs = join(dirname(inputs), 'stop-inputs');
  const { native, transport } = fixtureTransport(pool, stopInputs, message => process.stderr.write(message + '\n'));
  let launch: Launch | undefined;
  let dispatch: Dispatch | undefined;
  let submitted = false;
  let since: string;
  const ids = new Map<Role, string>();
  const common = ['--network', pool, '--restart', 'no', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
    '--label', 'mdn.fixture=' + fixture, '--mount', 'type=bind,src=' + stopInputs + ',dst=/inputs,readonly',
    '--cpus', '1', '--pids-limit', '128'];

  async function start(role: Role, image: string, memory: string, args: string[]) {
    const id = await docker('run', '-d', ...(role === 'client' ? [] : ['--platform', 'linux/amd64']), '--name', pool + '-' + role, '--network-alias', role, ...common,
      '--memory', memory, '--memory-swap', memory,
      ...(role === 'client' ? ['--env', 'FOUNDRY_FIXTURE_EXECUTORS=executor'] : []), image, ...args);
    ids.set(role, id);
    return readRuntime(id, pool);
  }

  async function assertMembership(expected: Launch) {
    const [network] = JSON.parse(await docker('network', 'inspect', expected.network));
    assert.equal(network.Name, pool);
    assert.equal(network.Internal, true);
    assert.deepEqual(Object.keys(network.Containers).sort(), [...ids.values()].sort());
    for (const role of roles) {
      const identity = expected.members[role];
      assert.deepEqual(await readRuntime(identity.id, pool), identity);
      const state = await container(identity.id);
      assert.equal(state.Config.Labels['mdn.fixture'], fixture);
      assert.equal(state.HostConfig.RestartPolicy.Name, 'no');
      assert.equal(state.RestartCount, 0);
      assert.equal(state.HostConfig.Privileged, false);
      assert.deepEqual(Object.keys(state.HostConfig.PortBindings ?? {}), []);
      assert.deepEqual(Object.keys(state.NetworkSettings.Networks), [pool]);
      assert.deepEqual(state.Mounts.map(({ Type, Destination, RW }) => [Type, Destination, RW]),
        [['bind', '/inputs', false]]);
    }
  }

  async function handle(request: SupervisorRequest) {
    if (request.action === 'launch') {
      assert.equal(launch, undefined);
      since = await docker('info', '--format', '{{.SystemTime}}');
      const network = await docker('network', 'create', '--internal', '--driver', 'bridge',
        '--label', 'mdn.fixture=' + fixture, pool);
      launch = { pool, network, members: {
        scheduler: await start('scheduler', scheduler, '768m', ['--external-host', 'scheduler',
          '--scheduler-policy', 'push-staged', '--min-ready-executors', '1',
          '--task-max-failures', '1', '--stage-max-failures', '1', '--no-executors-grace-period-seconds', '0',
          '--finished-job-data-clean-up-interval-seconds', '0', '--finished-job-state-clean-up-interval-seconds', '0']),
        executor: await start('executor', executor, '1152m', ['--id', 'executor', '--external-host', 'executor',
          '--scheduler-host', 'scheduler', '--vcores', '1', '--task-scheduling-policy', 'push-staged',
          '--scheduler-connect-timeout-seconds', '30', '--executor-heartbeat-interval-seconds', '2',
          '--memory-pool-size', '384MiB', '--max-temp-directory-size', '256MiB']),
        client: await start('client', fixture + '-client', '768m', ['sleep', 'infinity']),
      } };
      const deadline = Date.now() + 20_000;
      for (;;) {
        try {
          const { executors } = await native('ready');
          assert.deepEqual(executors.map((entry: { id: string }) => entry.id), ['executor']);
          break;
        } catch (error) {
          if (Date.now() >= deadline) throw error;
          await delay(250);
        }
      }
      await assertMembership(launch);
      // Keep the exact registered worker live while the scheduler admits the only job.
      await docker('pause', launch.members.executor.id);
      return { launch, supervisor: process.pid };
    }
    assert.ok(launch);
    await assertMembership(launch);
    if (request.action === 'submit') {
      assert.equal(submitted, false);
      submitted = true;
      const { attemptId, files } = request;
      const upstreamId = await transport.submitOrderFilter(attemptId, files.map(bytes => Buffer.from(bytes, 'base64')));
      dispatch = { attemptId, upstreamId };
      return dispatch;
    }
    assert.equal(request.action, 'stop');
    assert.ok(dispatch);
    const exits = {} as StopEvidence['exits'];
    for (const role of stopOrder) {
      const identity: RuntimeIdentity = launch.members[role];
      assert.deepEqual(await readRuntime(identity.id, pool), identity);
      assert.equal((await container(identity.id)).State.Paused, role === 'executor');
      if (role === 'executor') await docker('unpause', identity.id);
      await docker('kill', '--signal', 'KILL', identity.id);
      // Independently read the immutable container ID after kill, including process termination.
      assert.equal(await docker('wait', identity.id), '137');
      const stopped = await container(identity.id);
      const state = stopped.State;
      assert.equal(stopped.Id, identity.id);
      assert.equal(stopped.Image, identity.image);
      assert.equal(state.StartedAt, identity.startedAt);
      assert.ok(!state.Running && !state.Restarting && !state.Paused);
      assert.equal(state.Status, 'exited');
      assert.equal(state.Pid, 0);
      assert.equal(state.ExitCode, 137);
      assert.equal(stopped.RestartCount, 0);
      assert.ok(Date.parse(state.FinishedAt) >= Date.parse(identity.startedAt));
      exits[role] = { identity, finishedAt: state.FinishedAt, exitCode: state.ExitCode };
    }
    assert.ok(Date.parse(exits.executor.finishedAt) >= Date.parse(exits.scheduler.finishedAt));
    const [network] = JSON.parse(await docker('network', 'inspect', launch.network));
    assert.deepEqual(Object.keys(network.Containers), []);
    const until = await docker('info', '--format', '{{.SystemTime}}');
    const eventLines = await docker('events', '--since', since, '--until', until, '--format', '{{json .}}');
    const events: Event[] = eventLines.split('\n').map(line => JSON.parse(line));
    const networkEvents = events.filter(e => e.Type === 'network' && e.Actor.ID === launch!.network);
    // The creation event proves Docker's retained history reaches the start of this network.
    assert.equal(networkEvents[0]?.Action, 'create');
    const connected = networkEvents.flatMap(e => e.Action === 'connect' ? [e.Actor.Attributes.container ?? ''] : []).sort();
    assert.deepEqual(connected, [...ids.values()].sort());
    for (const [role, id] of ids) {
      const lifecycle = events.filter(e => e.Type === 'container' && e.Actor.ID === id &&
        ['start', 'restart', 'die'].includes(e.Action)).map(e => e.Action);
      assert.deepEqual(lifecycle, ['start', 'die'], role);
    }
    return { launch, dispatch, connected, exits } satisfies StopEvidence;
  }

  assert.ok(process.send);
  let busy = false;
  process.on('message', async (request: SupervisorRequest) => {
    assert.equal(busy, false);
    busy = true;
    try {
      const value = await handle(request);
      busy = false;
      process.send?.({ value });
    } catch (error) {
      busy = false;
      process.send?.({ error: error instanceof Error ? error.stack : String(error) });
    }
  });
}

// Importing readRuntime for independent readback never grants the supervisor's authority.
if (process.send && process.argv[2] === 'local-stop-supervisor') {
  await supervise();
}
