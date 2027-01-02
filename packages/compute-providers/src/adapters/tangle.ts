import { createHash, randomUUID } from 'node:crypto';

import {
  Sandbox,
  SandboxError,
  type CreateSandboxOptions,
  type SandboxInstance,
  type SandboxStatus,
} from '@tangle-network/sandbox';
import {
  TANGLE_CAPABILITIES as TANGLE_CAPABILITIES_VALUE,
  type ComputeProvider,
} from '@roomote/types';

import { raceWithAbort, throwIfAborted } from '../modal/abort';
import type {
  CommandOutputEvent,
  ComputeProviderCapabilities,
  ComputeProviderClient,
  CreateInstanceInput,
  CreateSnapshotInput,
  CreateSnapshotResult,
  CreatedInstance,
  DestroyInstanceInput,
  DestroyInstanceResult,
  EnterStandbyInput,
  EnterStandbyResult,
  FindSnapshotBySourceInstanceInput,
  GetCommandOutputInput,
  GetInstanceDomainsInput,
  GetInstanceDomainsResult,
  GetInstanceStatusInput,
  GetInstanceStatusResult,
  InstanceSummary,
  ListInstancesInput,
  ResumeFromStandbyInput,
  ResumeInstanceInput,
  RunCommandInput,
  RunCommandResult,
  SourceInstanceSnapshot,
  StreamCommandOutputInput,
  TangleConfig,
  WriteFileInput,
} from '../types';

export const DEFAULT_TANGLE_SANDBOX_BASE_URL = 'https://sandbox.tangle.tools';
export const DEFAULT_TANGLE_SANDBOX_IMAGE = 'universal';
export const DEFAULT_TANGLE_SANDBOX_RUNTIME = 'firecracker';
export const TANGLE_SNAPSHOT_HANDLE_PREFIX = 'tangle-snap:';

const LIST_PAGE_SIZE = 100;
const DEFAULT_DISK_GB = 20;

export class TangleClient implements ComputeProviderClient {
  public readonly vendor: ComputeProvider = 'tangle';
  public readonly capabilities: ComputeProviderCapabilities =
    TANGLE_CAPABILITIES_VALUE;

  private readonly client: Sandbox;

  public constructor(private readonly config: TangleConfig) {
    if (!config.apiKey) throw new Error('Tangle requires an apiKey');

    this.client = new Sandbox({
      apiKey: config.apiKey,
      baseUrl: config.baseUrl ?? DEFAULT_TANGLE_SANDBOX_BASE_URL,
    });
  }

  public async listInstances(
    input: ListInstancesInput,
  ): Promise<InstanceSummary[]> {
    const instances: InstanceSummary[] = [];
    let offset = 0;

    while (true) {
      throwIfAborted(input.signal);
      const page = await raceWithAbort({
        promise: this.client.list({ limit: LIST_PAGE_SIZE, offset }),
        signal: input.signal,
        abortMessage: 'Listing Tangle sandboxes was aborted',
      });

      for (const sandbox of page) {
        if (sandbox.status !== 'deleted') {
          instances.push(summarize(sandbox));
        }
      }

      if (page.length < LIST_PAGE_SIZE) break;
      offset += page.length;
    }

    return instances;
  }

  public async getInstanceStatus(
    input: GetInstanceStatusInput,
  ): Promise<GetInstanceStatusResult> {
    const sandbox = await this.getSandbox(input.instanceId, input.signal, {
      allowMissing: true,
    });
    if (!sandbox) return { status: 'stopped' };

    await raceWithAbort({
      promise: sandbox.refresh(input.signal),
      signal: input.signal,
      abortMessage: `Refreshing Tangle sandbox ${input.instanceId} was aborted`,
    });

    const summary = summarize(sandbox);
    return {
      status: summary.status,
      timeoutRemainingMs: summary.timeoutRemainingMs,
    };
  }

  public async createInstance(
    input: CreateInstanceInput,
  ): Promise<CreatedInstance> {
    throwIfAborted(input.signal);
    const name = input.idempotencyKey
      ? deriveTangleSandboxName(input.idempotencyKey)
      : `roomote-${randomUUID()}`.slice(0, 64);
    const created = await this.createSandbox(
      {
        name,
        agent: false,
        environment: this.config.image ?? DEFAULT_TANGLE_SANDBOX_IMAGE,
        runtime: this.config.runtime ?? DEFAULT_TANGLE_SANDBOX_RUNTIME,
        metadata: { ...(input.metadata ?? {}), ...(input.tags ?? {}) },
        ...(input.idempotencyKey
          ? { idempotencyKey: input.idempotencyKey }
          : {}),
        ...this.createResources(),
        ...this.createLifetime(),
        ...this.createPullCredential(),
      },
      input.signal,
      `Creating Tangle sandbox ${name} was aborted`,
    );

    try {
      const domains = await this.createPreviewDomains(
        created,
        input.ports ?? [],
        input.signal,
      );
      return {
        instanceId: created.id,
        status: mapStatus(created.status),
        domains,
      };
    } catch (error) {
      if (!input.idempotencyKey) {
        await this.cleanupSandboxAfterFailure(
          created.id,
          'create_instance_post_create',
        );
      }
      throw error;
    }
  }

  public async destroyInstance(
    input: DestroyInstanceInput,
  ): Promise<DestroyInstanceResult> {
    const sandbox = await this.getSandbox(input.instanceId, input.signal, {
      allowMissing: true,
    });
    if (!sandbox) return {};

    try {
      await raceWithAbort({
        promise: sandbox.delete(),
        signal: input.signal,
        abortMessage: `Deleting Tangle sandbox ${input.instanceId} was aborted`,
      });
    } catch (error) {
      if (!isNotFound(error)) throw error;
    }
    return {};
  }

  public async enterStandby(
    input: EnterStandbyInput,
  ): Promise<EnterStandbyResult> {
    throwIfAborted(input.signal);
    const sandbox = await this.getSandbox(input.instanceId, input.signal);

    if (input.commandId) {
      const pid = parseCommandId(input.commandId);
      const process = await raceWithAbort({
        promise: sandbox.process.get(pid),
        signal: input.signal,
        abortMessage: `Looking up Tangle process ${input.commandId} was aborted`,
      });
      if (process) {
        try {
          await raceWithAbort({
            promise: process.kill('SIGTERM', { tree: true }),
            signal: input.signal,
            abortMessage: `Stopping worker ${input.commandId} in Tangle sandbox ${input.instanceId} was aborted`,
          });
        } catch (error) {
          if (!isNotFound(error)) throw error;
        }
      }
    }

    await raceWithAbort({
      promise: sandbox.stop(),
      signal: input.signal,
      abortMessage: `Stopping Tangle sandbox ${input.instanceId} was aborted`,
    });

    return { resumeHandle: input.instanceId };
  }

  public async resumeFromStandby(
    input: ResumeFromStandbyInput,
  ): Promise<CreatedInstance> {
    throwIfAborted(input.signal);
    const sandbox = await this.getSandbox(input.resumeHandle, input.signal);
    await raceWithAbort({
      promise: sandbox.resume({ signal: input.signal }),
      signal: input.signal,
      abortMessage: `Resuming Tangle sandbox ${input.resumeHandle} was aborted`,
    });
    const domains = await this.createPreviewDomains(
      sandbox,
      input.ports ?? [],
      input.signal,
    );
    return {
      instanceId: input.resumeHandle,
      sourceSnapshotId: input.resumeHandle,
      status: 'running',
      domains,
    };
  }

  public async getInstanceDomains(
    input: GetInstanceDomainsInput,
  ): Promise<GetInstanceDomainsResult> {
    const sandbox = await this.getSandbox(input.instanceId, input.signal);
    return {
      domains: await this.createPreviewDomains(
        sandbox,
        input.ports,
        input.signal,
      ),
    };
  }

  public async runCommand(input: RunCommandInput): Promise<RunCommandResult> {
    throwIfAborted(input.signal);
    const sandbox = await this.getSandbox(input.instanceId, input.signal);
    const process = await raceWithAbort({
      promise:
        input.args && input.args.length > 0
          ? sandbox.process.spawnExact(input.cmd, input.args, {
              cwd: input.cwd,
              env: input.env,
              timeoutMs: 0,
            })
          : sandbox.process.spawn(input.cmd, {
              cwd: input.cwd,
              env: input.env,
              timeoutMs: 0,
            }),
      signal: input.signal,
      abortMessage: `Running command in Tangle sandbox ${input.instanceId} was aborted`,
    });

    const commandId = String(process.pid);

    if (input.detached) {
      if (input.onExit) {
        void process
          .wait()
          .then((exitCode) => input.onExit?.({ exitCode }))
          .catch((error: unknown) => {
            console.error(
              `[TangleClient] Detached command ${commandId} wait failed ${JSON.stringify(
                {
                  instanceId: input.instanceId,
                  error: error instanceof Error ? error.message : String(error),
                },
              )}`,
            );
          });
      }
      return { commandId, exitCode: null };
    }

    let stdout = '';
    let stderr = '';
    for await (const entry of process.logs()) {
      throwIfAborted(input.signal);
      if (entry.type === 'stdout') {
        stdout += entry.data;
        input.onOutput?.({ stream: 'stdout', data: entry.data });
      } else if (entry.type === 'stderr') {
        stderr += entry.data;
        input.onOutput?.({ stream: 'stderr', data: entry.data });
      }
    }

    const exitCode = await raceWithAbort({
      promise: process.wait(),
      signal: input.signal,
      abortMessage: `Waiting for Tangle command ${commandId} was aborted`,
    });

    return { commandId, exitCode, stdout, stderr };
  }

  public async *streamCommandOutput(
    input: StreamCommandOutputInput,
  ): AsyncIterable<CommandOutputEvent> {
    const sandbox = await this.getSandbox(input.instanceId, input.signal);
    const process = await raceWithAbort({
      promise: sandbox.process.get(parseCommandId(input.commandId)),
      signal: input.signal,
      abortMessage: `Streaming Tangle command ${input.commandId} was aborted`,
    });
    if (!process) {
      throw new Error(
        `Tangle sandbox ${input.instanceId} has no process ${input.commandId}`,
      );
    }

    for await (const entry of process.logs()) {
      throwIfAborted(input.signal);
      if (entry.type === 'stdout' || entry.type === 'stderr') {
        yield { stream: entry.type, data: entry.data };
      }
    }
  }

  public async getCommandOutput(input: GetCommandOutputInput): Promise<string> {
    let output = '';
    for await (const event of this.streamCommandOutput(input)) {
      if (
        input.stream === undefined ||
        input.stream === 'both' ||
        input.stream === event.stream
      ) {
        output += event.data;
      }
    }
    return output;
  }

  public async writeFiles(input: WriteFileInput): Promise<void> {
    const sandbox = await this.getSandbox(input.instanceId, input.signal);
    for (const file of input.files) {
      throwIfAborted(input.signal);
      await raceWithAbort({
        promise: sandbox.fs.uploadData(file.path, file.content),
        signal: input.signal,
        abortMessage: `Writing ${file.path} to Tangle sandbox ${input.instanceId} was aborted`,
      });
    }
  }

  public async createSnapshot(
    input: CreateSnapshotInput,
  ): Promise<CreateSnapshotResult> {
    throwIfAborted(input.signal);
    const sandbox = await this.getSandbox(input.instanceId, input.signal);
    const snapshot = await raceWithAbort({
      promise: sandbox.snapshot(),
      signal: input.signal,
      abortMessage: `Creating snapshot for Tangle sandbox ${input.instanceId} was aborted`,
    });
    const snapshotId = encodeTangleSnapshotHandle(
      input.instanceId,
      snapshot.snapshotId,
    );

    await input.onSnapshotCreated?.(snapshotId);

    await this.destroyInstance({
      instanceId: input.instanceId,
      signal: input.signal,
    });

    return { snapshotId };
  }

  public async findSnapshotBySourceInstance(
    input: FindSnapshotBySourceInstanceInput,
  ): Promise<SourceInstanceSnapshot | null> {
    const listed = await raceWithAbort({
      promise: this.client.listSnapshots({ sandboxId: input.instanceId }),
      signal: input.signal,
      abortMessage: `Listing Tangle snapshots for ${input.instanceId} was aborted`,
    });

    const matches = listed.snapshots
      .filter((snapshot) => snapshot.sandboxId === input.instanceId)
      .filter((snapshot) =>
        input.since ? snapshot.createdAt >= input.since : true,
      )
      .filter((snapshot) =>
        input.until ? snapshot.createdAt <= input.until : true,
      )
      .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());

    const latest = matches[0];
    if (!latest) return null;

    return {
      snapshotId: encodeTangleSnapshotHandle(
        latest.sandboxId,
        latest.snapshotId,
      ),
      sourceInstanceId: latest.sandboxId,
      status: 'created',
      createdAt: latest.createdAt,
    };
  }

  public async resumeFromSnapshot(
    input: ResumeInstanceInput,
  ): Promise<CreatedInstance> {
    throwIfAborted(input.signal);
    const handle = decodeTangleSnapshotHandle(input.sourceSnapshotId);
    const created = await this.createSandbox(
      {
        agent: false,
        fromSnapshot: handle.snapshotId,
        fromSandboxId: handle.sandboxId,
        environment: this.config.image ?? DEFAULT_TANGLE_SANDBOX_IMAGE,
        runtime: this.config.runtime ?? DEFAULT_TANGLE_SANDBOX_RUNTIME,
        metadata: { ...(input.metadata ?? {}), ...(input.tags ?? {}) },
        ...(input.idempotencyKey
          ? { idempotencyKey: input.idempotencyKey }
          : {}),
        ...this.createResources(),
        ...this.createLifetime(),
        ...this.createPullCredential(),
      },
      input.signal,
      `Resuming Tangle snapshot ${input.sourceSnapshotId} was aborted`,
    );

    try {
      const domains = await this.createPreviewDomains(
        created,
        input.ports ?? [],
        input.signal,
      );
      return {
        instanceId: created.id,
        sourceSnapshotId: input.sourceSnapshotId,
        status: mapStatus(created.status),
        domains,
      };
    } catch (error) {
      if (!input.idempotencyKey) {
        await this.cleanupSandboxAfterFailure(
          created.id,
          'resume_from_snapshot_post_create',
        );
      }
      throw error;
    }
  }

  private async createSandbox(
    options: CreateSandboxOptions,
    signal: AbortSignal | undefined,
    abortMessage: string,
  ): Promise<SandboxInstance> {
    return raceWithAbort({
      promise: this.client.create(options, { signal }),
      signal,
      abortMessage,
      onLateResolve: async (lateSandbox) => {
        if (!options.idempotencyKey) {
          await this.cleanupSandboxAfterFailure(
            lateSandbox.id,
            'create_late_abort',
          );
        }
      },
    });
  }

  private async getSandbox(
    instanceId: string,
    signal?: AbortSignal,
  ): Promise<SandboxInstance>;
  private async getSandbox(
    instanceId: string,
    signal: AbortSignal | undefined,
    options: { allowMissing: true },
  ): Promise<SandboxInstance | null>;
  private async getSandbox(
    instanceId: string,
    signal?: AbortSignal,
    options?: { allowMissing?: boolean },
  ): Promise<SandboxInstance | null> {
    const sandbox = await raceWithAbort({
      promise: this.client.get(instanceId),
      signal,
      abortMessage: `Connecting to Tangle sandbox ${instanceId} was aborted`,
    });
    if (!sandbox) {
      if (options?.allowMissing) return null;
      throw new Error(`Tangle sandbox ${instanceId} was not found`);
    }
    return sandbox;
  }

  private async createPreviewDomains(
    sandbox: SandboxInstance,
    ports: number[],
    signal?: AbortSignal,
  ): Promise<Record<string, string>> {
    const domains: Record<string, string> = {};
    for (const port of ports) {
      // Roomote asks for preview URLs when the sandbox is created, before the
      // worker or a user app is listening. `create` already returns the public
      // URL. `waitUntilReady` waits until something answers on 0.0.0.0 and
      // times out when the port is still empty.
      const link = await raceWithAbort({
        promise: sandbox.previewLinks.create(port),
        signal,
        abortMessage: `Creating Tangle preview for port ${port} was aborted`,
      });
      if (!link.url) {
        throw new Error(
          `Tangle preview for sandbox ${sandbox.id} port ${port} has no URL`,
        );
      }
      domains[String(port)] = link.url;
    }
    return domains;
  }

  private createResources(): Pick<CreateSandboxOptions, 'resources'> {
    const memoryMB = this.config.memoryMiB;
    const cpuCores = this.config.cpuCores;
    const diskGB = this.config.diskGB ?? DEFAULT_DISK_GB;
    if (
      memoryMB === undefined &&
      cpuCores === undefined &&
      !this.config.diskGB
    ) {
      return { resources: { diskGB } };
    }
    return {
      resources: {
        ...(cpuCores !== undefined ? { cpuCores } : {}),
        ...(memoryMB !== undefined ? { memoryMB } : {}),
        diskGB,
      },
    };
  }

  private createLifetime(): Pick<
    CreateSandboxOptions,
    'maxLifetimeSeconds' | 'deleteAfterStoppedSeconds'
  > {
    return {
      ...(this.config.timeoutMs
        ? { maxLifetimeSeconds: Math.ceil(this.config.timeoutMs / 1_000) }
        : {}),
      ...(this.config.standbyTtlMs
        ? {
            deleteAfterStoppedSeconds: Math.max(
              300,
              Math.ceil(this.config.standbyTtlMs / 1_000),
            ),
          }
        : {}),
    };
  }

  private createPullCredential(): Pick<
    CreateSandboxOptions,
    'imagePullCredential'
  > {
    if (
      this.config.registryUsername &&
      this.config.registryPassword &&
      this.config.image
    ) {
      return {
        imagePullCredential: {
          username: this.config.registryUsername,
          password: this.config.registryPassword,
        },
      };
    }
    return {};
  }

  private async cleanupSandboxAfterFailure(
    instanceId: string,
    context: string,
  ): Promise<void> {
    try {
      const sandbox = await this.client.get(instanceId);
      await sandbox?.delete();
    } catch (error) {
      if (isNotFound(error)) return;
      console.error(
        `[TangleClient] Failed to clean up sandbox after ${context} ${JSON.stringify(
          {
            instanceId,
            error: error instanceof Error ? error.message : String(error),
          },
        )}`,
      );
    }
  }
}

export function deriveTangleSandboxName(idempotencyKey: string): string {
  const digest = createHash('sha256').update(idempotencyKey).digest('hex');
  return `roomote-${digest.slice(0, 32)}`;
}

export function encodeTangleSnapshotHandle(
  sandboxId: string,
  snapshotId: string,
): string {
  return `${TANGLE_SNAPSHOT_HANDLE_PREFIX}${sandboxId}:${snapshotId}`;
}

export function decodeTangleSnapshotHandle(handle: string): {
  sandboxId: string;
  snapshotId: string;
} {
  if (!handle.startsWith(TANGLE_SNAPSHOT_HANDLE_PREFIX)) {
    throw new Error(
      `Tangle snapshot handle must start with ${TANGLE_SNAPSHOT_HANDLE_PREFIX}`,
    );
  }
  const rest = handle.slice(TANGLE_SNAPSHOT_HANDLE_PREFIX.length);
  const separator = rest.indexOf(':');
  if (separator <= 0 || separator === rest.length - 1) {
    throw new Error(`Tangle snapshot handle ${handle} is missing an id`);
  }
  return {
    sandboxId: rest.slice(0, separator),
    snapshotId: rest.slice(separator + 1),
  };
}

export function isTangleSnapshotHandle(handle: string): boolean {
  return handle.startsWith(TANGLE_SNAPSHOT_HANDLE_PREFIX);
}

function summarize(sandbox: SandboxInstance): InstanceSummary {
  const endsAt = sandbox.lifetime?.endsAt;
  return {
    instanceId: sandbox.id,
    status: mapStatus(sandbox.status),
    timeoutRemainingMs: endsAt ? Math.max(0, endsAt.getTime() - Date.now()) : 0,
    createdAt: sandbox.createdAt,
  };
}

function mapStatus(status: SandboxStatus): InstanceSummary['status'] {
  switch (status) {
    case 'running':
      return 'running';
    case 'pending':
    case 'provisioning':
      return 'pending';
    case 'stopped':
    case 'expired':
    case 'deleted':
      return 'stopped';
    case 'failed':
      return 'failed';
    default:
      return 'unknown';
  }
}

function parseCommandId(commandId: string): number {
  const pid = Number(commandId);
  if (!Number.isInteger(pid) || pid <= 0) {
    throw new Error(`Tangle command id ${commandId} is not a process id`);
  }
  return pid;
}

function isNotFound(error: unknown): boolean {
  return (
    error instanceof SandboxError &&
    (error.status === 404 || error.catalogCode === 'NOT_FOUND')
  );
}
