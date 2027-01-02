import {
  type ComputeProviderLaunchMode,
  type NamedPort,
  serializeError,
} from '@roomote/types';

import { generateProxyPorts, getExposedPorts } from '../environment-machine';
import { createComputeProviderClient } from '../factory';
import { throwIfAborted } from '../modal/abort';
import { loadSandboxBootstrapFiles } from '../sandbox/bootstrap-files';
import { getWorkerRelease } from '../sandbox/worker-release-cache';
import { loadLocalWorkerReleaseWithVersion } from '../sandbox/utils';
import type {
  ComputeProviderClient,
  ComputeProviderMutationObserver,
  TangleConfig,
} from '../types';

const REMOTE_BOOTSTRAP_DIR = '/tmp/roomote-bootstrap';
const INSTALL_SCRIPT_PATH = `${REMOTE_BOOTSTRAP_DIR}/install-worker.sh`;
const WORKER_TARBALL_PATH = `${REMOTE_BOOTSTRAP_DIR}/worker.tar.gz`;

type TangleLifecycleClient = Pick<
  ComputeProviderClient,
  | 'vendor'
  | 'createInstance'
  | 'resumeFromStandby'
  | 'resumeFromSnapshot'
  | 'writeFiles'
  | 'runCommand'
  | 'getInstanceDomains'
  | 'destroyInstance'
  | 'enterStandby'
>;

export interface CreateTangleMachineOptions {
  tangleApiKey: string;
  tangleBaseUrl?: string;
  tangleImage?: string;
  tangleRuntime?: 'docker' | 'firecracker';
  timeoutMs?: number;
  memoryMiB?: number;
  cpuCores?: number;
  diskGB?: number;
  registryUsername?: string;
  registryPassword?: string;
  idempotencyKey?: string;
  namedPorts?: NamedPort[];
  proxyPorts?: Record<string, number>;
  localTarballPath?: string;
  signal?: AbortSignal;
  createInstanceTimeoutMs?: number;
  bootstrapTimeoutMs?: number;
  computeClient?: TangleLifecycleClient;
  onMutation?: ComputeProviderMutationObserver;
}

export interface TangleMachine {
  machineId: string;
  proxyPorts: Record<string, number>;
  sourceSnapshotId?: string;
  domain: (port: number) => string;
}

export type TangleLaunchOptions =
  | {
      launchMode: 'fresh';
      resumeHandle?: undefined;
      sourceSnapshotId?: undefined;
    }
  | {
      launchMode: 'task_standby';
      resumeHandle: string;
      sourceSnapshotId?: undefined;
    }
  | {
      launchMode: 'environment_snapshot' | 'task_snapshot';
      sourceSnapshotId: string;
      resumeHandle?: undefined;
    };

export type CreateTangleMachineParams = CreateTangleMachineOptions &
  TangleLaunchOptions;

export async function createTangleMachine(
  options: CreateTangleMachineParams,
): Promise<TangleMachine> {
  const createSignal = options.createInstanceTimeoutMs
    ? AbortSignal.timeout(options.createInstanceTimeoutMs)
    : options.signal;
  throwIfAborted(createSignal);
  const proxyPorts =
    options.proxyPorts ?? generateProxyPorts(options.namedPorts);
  const ports = getExposedPorts(options.namedPorts, proxyPorts);
  const forkSnapshotId =
    options.launchMode === 'environment_snapshot' ||
    options.launchMode === 'task_snapshot'
      ? options.sourceSnapshotId
      : undefined;
  const release =
    options.launchMode !== 'task_standby'
      ? options.localTarballPath
        ? loadLocalWorkerReleaseWithVersion(options.localTarballPath)
        : await getWorkerRelease()
      : undefined;

  const config: TangleConfig = {
    apiKey: options.tangleApiKey,
    ...(options.tangleBaseUrl ? { baseUrl: options.tangleBaseUrl } : {}),
    ...(options.tangleImage ? { image: options.tangleImage } : {}),
    ...(options.tangleRuntime ? { runtime: options.tangleRuntime } : {}),
    ...(options.timeoutMs !== undefined
      ? { timeoutMs: options.timeoutMs }
      : {}),
    ...(options.memoryMiB !== undefined
      ? { memoryMiB: options.memoryMiB }
      : {}),
    ...(options.cpuCores !== undefined ? { cpuCores: options.cpuCores } : {}),
    ...(options.diskGB !== undefined ? { diskGB: options.diskGB } : {}),
    ...(options.registryUsername
      ? { registryUsername: options.registryUsername }
      : {}),
    ...(options.registryPassword
      ? { registryPassword: options.registryPassword }
      : {}),
  };
  const computeClient =
    options.computeClient ??
    createComputeProviderClient({ provider: 'tangle', config });
  if (computeClient.vendor !== 'tangle') {
    throw new Error('createTangleMachine requires a Tangle compute client');
  }

  const operation = options.resumeHandle
    ? 'resume_from_standby'
    : forkSnapshotId
      ? 'resume_from_snapshot'
      : 'create_instance';
  const operationLabel = options.resumeHandle
    ? 'resumeFromStandby'
    : forkSnapshotId
      ? 'resumeFromSnapshot'
      : 'createInstance';
  const mutationSourceSnapshotId =
    options.resumeHandle ?? forkSnapshotId ?? null;
  await options.onMutation?.({
    provider: 'tangle',
    operation,
    eventType: 'started',
    message: options.resumeHandle
      ? `Calling resumeFromStandby for Tangle sandbox ${options.resumeHandle}.`
      : forkSnapshotId
        ? `Calling resumeFromSnapshot for Tangle from ${forkSnapshotId}.`
        : 'Calling createInstance for Tangle sandbox.',
    details: {
      launchMode: options.launchMode as ComputeProviderLaunchMode,
      sourceSnapshotId: mutationSourceSnapshotId,
      ports,
    },
  });

  let created: { instanceId: string };
  try {
    if (options.resumeHandle) {
      if (!computeClient.resumeFromStandby) {
        throw new Error(
          'Tangle compute client does not support standby resume',
        );
      }
      created = await computeClient.resumeFromStandby({
        resumeHandle: options.resumeHandle,
        ports,
        signal: createSignal,
      });
    } else if (forkSnapshotId) {
      created = await computeClient.resumeFromSnapshot({
        sourceSnapshotId: forkSnapshotId,
        idempotencyKey: options.idempotencyKey,
        ports,
        metadata: release
          ? { workerReleaseTag: `worker-v${release.version}` }
          : undefined,
        signal: createSignal,
      });
    } else {
      created = await computeClient.createInstance({
        idempotencyKey: options.idempotencyKey,
        ports,
        metadata: release
          ? { workerReleaseTag: `worker-v${release.version}` }
          : undefined,
        signal: createSignal,
      });
    }
    await options.onMutation?.({
      provider: 'tangle',
      operation,
      eventType: 'completed',
      instanceId: created.instanceId,
      message: `${operationLabel} completed for Tangle sandbox ${created.instanceId}.`,
      details: {
        launchMode: options.launchMode as ComputeProviderLaunchMode,
        sourceSnapshotId: mutationSourceSnapshotId,
        ports,
      },
    });
  } catch (error) {
    await options.onMutation?.({
      provider: 'tangle',
      operation,
      eventType: 'failed',
      message: `${operationLabel} failed for Tangle sandbox.`,
      details: {
        launchMode: options.launchMode as ComputeProviderLaunchMode,
        sourceSnapshotId: mutationSourceSnapshotId,
        ports,
        error: serializeError(error).message,
      },
    });
    throw error;
  }

  if (release) {
    const bootstrapTimeoutSignal = options.bootstrapTimeoutMs
      ? AbortSignal.timeout(options.bootstrapTimeoutMs)
      : undefined;
    const bootstrapSignal =
      bootstrapTimeoutSignal && options.signal
        ? AbortSignal.any([bootstrapTimeoutSignal, options.signal])
        : (bootstrapTimeoutSignal ?? options.signal);
    try {
      const { files } = loadSandboxBootstrapFiles(REMOTE_BOOTSTRAP_DIR);
      files.push({ path: WORKER_TARBALL_PATH, content: release.archive });
      await computeClient.writeFiles({
        instanceId: created.instanceId,
        files,
        signal: bootstrapSignal,
      });
      const install = await computeClient.runCommand({
        instanceId: created.instanceId,
        cmd: 'bash',
        args: [INSTALL_SCRIPT_PATH],
        env: {
          HOME: '/home/agent',
          WORKER_RELEASE_ARCHIVE_PATH: WORKER_TARBALL_PATH,
        },
        signal: bootstrapSignal,
      });
      if (install.exitCode !== 0) {
        throw new Error(
          `Tangle worker install failed with exit code ${install.exitCode}: ${install.stderr ?? install.stdout ?? 'no output'}`,
        );
      }
    } catch (error) {
      await computeClient
        .destroyInstance({ instanceId: created.instanceId })
        .catch(() => {});
      throw error;
    }
  }

  let domains: Record<string, string> | undefined;
  try {
    domains = ports.length
      ? (
          await computeClient.getInstanceDomains?.({
            instanceId: created.instanceId,
            ports,
            signal: options.signal,
          })
        )?.domains
      : {};
    if (ports.length && !domains) {
      throw new Error('Tangle compute client does not support preview URLs');
    }
  } catch (error) {
    const cleanup = options.resumeHandle
      ? computeClient.enterStandby?.({ instanceId: created.instanceId })
      : computeClient.destroyInstance({ instanceId: created.instanceId });
    await cleanup?.catch(() => {});
    throw error;
  }

  const sourceSnapshotId = options.resumeHandle ?? forkSnapshotId;
  return {
    machineId: created.instanceId,
    proxyPorts,
    ...(sourceSnapshotId ? { sourceSnapshotId } : {}),
    domain: (port) => {
      const domain = domains?.[String(port)];
      if (!domain) {
        throw new Error(
          `Tangle sandbox ${created.instanceId} has no preview URL for port ${port}`,
        );
      }
      return domain;
    },
  };
}
