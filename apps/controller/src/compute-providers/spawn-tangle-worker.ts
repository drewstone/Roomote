import {
  NonRetryableSpawnError,
  TaskPayloadKind,
  getPrimaryPortFromConfig,
} from '@roomote/types';
import {
  type TaskRun,
  createComputeProviderMutationEventRecorder,
  db,
} from '@roomote/db/server';
import { stampTaskRunMilestone } from '@roomote/sdk/server';
import {
  buildComputeProviderMutationDetails,
  buildTangleWorkerEnv,
  createComputeProviderClient,
  createTangleMachine,
  isTangleSnapshotHandle,
  resolveAuthBypassHeaderName,
  resolveAuthBypassValue,
} from '@roomote/compute-providers';

import { primeEnvironmentOidcForMachine } from '../sandbox-oidc';
import {
  getNamedPortsForTaskRun,
  shouldEnableAuthBypassForTaskRun,
  updateTaskRunMachine,
} from '../utils';
import {
  prepareHostedWorkerLaunch,
  type CredentialEgressLifecycle,
} from '../credential-egress';
import { resolveTaskSandboxMemoryMiB } from './task-sandbox-resources';
import {
  COMPUTE_BOOTSTRAP_TIMEOUT_MS,
  COMPUTE_CREATE_INSTANCE_TIMEOUT_MS,
} from './timeouts';

function getWorkerLaunchCommand(
  taskRun: TaskRun,
): 'snapshot' | 'resume' | 'run' {
  return taskRun.payloadKind === TaskPayloadKind.SnapshotEnvironment
    ? 'snapshot'
    : taskRun.payloadKind === TaskPayloadKind.SnapshotResume
      ? 'resume'
      : 'run';
}

function getWorkerLaunchArgs(taskRun: TaskRun, machineId: string): string[] {
  const command = getWorkerLaunchCommand(taskRun);

  return taskRun.payloadKind === TaskPayloadKind.SnapshotEnvironment
    ? [
        'snapshot',
        '--task-run-id',
        taskRun.id.toString(),
        '--environment-id',
        taskRun.payload.environmentId ?? '',
        '--sandbox-id',
        machineId,
      ]
    : [command, taskRun.id.toString()];
}

export async function spawnTangleWorker(
  taskRun: TaskRun,
  authToken: string,
  config: {
    tangleApiKey: string;
    tangleBaseUrl?: string;
    tangleImage?: string;
    tangleRuntime?: 'docker' | 'firecracker';
    tangleTimeoutMs: number;
    tangleRegistryUsername?: string;
    tangleRegistryPassword?: string;
    localTarballPath?: string;
    deploymentSlug?: string;
    credentialEgress?: CredentialEgressLifecycle;
  },
): Promise<{ machineId: string; sandboxCmdId?: string }> {
  const { namedPorts, environmentSnapshotId, environmentConfig } =
    await getNamedPortsForTaskRun(taskRun);

  let launchOptions:
    | { launchMode: 'fresh' }
    | { launchMode: 'environment_snapshot'; sourceSnapshotId: string }
    | { launchMode: 'task_snapshot'; sourceSnapshotId: string }
    | { launchMode: 'task_standby'; resumeHandle: string };

  if (taskRun.payloadKind === TaskPayloadKind.SnapshotResume) {
    const snapshotId = taskRun.sourceSnapshotId;
    if (!snapshotId) {
      throw new NonRetryableSpawnError(
        `SnapshotResume task run #${taskRun.id} missing sourceSnapshotId`,
      );
    }
    launchOptions = isTangleSnapshotHandle(snapshotId)
      ? { launchMode: 'task_snapshot', sourceSnapshotId: snapshotId }
      : { launchMode: 'task_standby', resumeHandle: snapshotId };
  } else if (taskRun.payloadKind === TaskPayloadKind.SnapshotEnvironment) {
    launchOptions = { launchMode: 'fresh' };
  } else {
    const snapshotId =
      taskRun.sourceSnapshotId ?? environmentSnapshotId ?? undefined;
    launchOptions = snapshotId
      ? { launchMode: 'environment_snapshot', sourceSnapshotId: snapshotId }
      : { launchMode: 'fresh' };
  }

  if (
    taskRun.payloadKind === TaskPayloadKind.SnapshotEnvironment &&
    !taskRun.payload.environmentId
  ) {
    throw new NonRetryableSpawnError(
      `SnapshotEnvironment task run #${taskRun.id} missing environmentId in payload`,
    );
  }

  const sandboxResources = await resolveTaskSandboxMemoryMiB(
    taskRun,
    environmentConfig,
  );
  const authBypassEnabled = shouldEnableAuthBypassForTaskRun({
    environmentConfig,
    namedPorts,
  });
  const authBypassValue = authBypassEnabled
    ? resolveAuthBypassValue(environmentConfig)
    : undefined;
  const authBypassHeaderName = authBypassEnabled
    ? resolveAuthBypassHeaderName(environmentConfig)
    : undefined;
  const environmentId = taskRun.payload.environmentId;
  const mutationContext = {
    launchMode: launchOptions.launchMode,
    sourceSnapshotId:
      'resumeHandle' in launchOptions
        ? launchOptions.resumeHandle
        : 'sourceSnapshotId' in launchOptions
          ? launchOptions.sourceSnapshotId
          : null,
    ports: namedPorts.map(({ port }) => port),
  };
  const recordMutation = createComputeProviderMutationEventRecorder(
    db,
    { runId: taskRun.id, taskId: taskRun.taskId },
    { logPrefix: 'spawnTangleWorker', logger: console },
  );
  const computeClient = createComputeProviderClient({
    provider: 'tangle',
    config: {
      apiKey: config.tangleApiKey,
      baseUrl: config.tangleBaseUrl,
      image: config.tangleImage,
      runtime: config.tangleRuntime,
      timeoutMs: config.tangleTimeoutMs,
      memoryMiB: sandboxResources.memoryMiB,
      registryUsername: config.tangleRegistryUsername,
      registryPassword: config.tangleRegistryPassword,
    },
  });

  await stampTaskRunMilestone({
    runId: taskRun.id,
    field: 'provisionStartedAt',
    launchMode: launchOptions.launchMode,
  });

  const launchHostedWorker = await prepareHostedWorkerLaunch({
    credentialEgress: config.credentialEgress,
    taskRun,
    provider: 'tangle',
  });

  const machine = await createTangleMachine({
    tangleApiKey: config.tangleApiKey,
    tangleBaseUrl: config.tangleBaseUrl,
    tangleImage: config.tangleImage,
    tangleRuntime: config.tangleRuntime,
    timeoutMs: config.tangleTimeoutMs,
    memoryMiB: sandboxResources.memoryMiB,
    registryUsername: config.tangleRegistryUsername,
    registryPassword: config.tangleRegistryPassword,
    idempotencyKey: `roomote-task-${taskRun.taskId}`,
    namedPorts,
    localTarballPath: config.localTarballPath,
    createInstanceTimeoutMs: COMPUTE_CREATE_INSTANCE_TIMEOUT_MS,
    bootstrapTimeoutMs: COMPUTE_BOOTSTRAP_TIMEOUT_MS,
    computeClient,
    onMutation: recordMutation,
    ...launchOptions,
  });

  let launchedCommandId: string | undefined;
  try {
    await updateTaskRunMachine({
      taskRun,
      vendor: 'tangle',
      machineId: machine.machineId,
      namedPorts,
      domainFn: machine.domain,
      proxyPorts: machine.proxyPorts,
      explicitPrimaryPortName: getPrimaryPortFromConfig(
        environmentConfig?.ports,
      )?.name,
      sourceSnapshotId: machine.sourceSnapshotId ?? null,
      authBypassValue,
      authBypassHeaderName,
      configuredMemoryMiB: sandboxResources.memoryMiB,
    });
    await stampTaskRunMilestone({
      runId: taskRun.id,
      field: 'provisionReadyAt',
    });
    if (environmentId && environmentConfig) {
      await primeEnvironmentOidcForMachine({
        taskId: taskRun.taskId,
        environmentId,
        environmentConfig,
        computeProvider: 'tangle',
        computeProviderId: machine.machineId,
        runId: taskRun.id,
        context:
          launchOptions.launchMode === 'task_standby'
            ? 'Standby-resumed Tangle launch'
            : launchOptions.launchMode === 'environment_snapshot' ||
                launchOptions.launchMode === 'task_snapshot'
              ? 'Snapshot-restored Tangle launch'
              : 'Fresh Tangle launch',
      });
    }

    const args = getWorkerLaunchArgs(taskRun, machine.machineId);
    await recordMutation({
      provider: 'tangle',
      operation: 'run_command',
      eventType: 'started',
      instanceId: machine.machineId,
      message: `Launching detached worker for Tangle sandbox ${machine.machineId}.`,
      details: buildComputeProviderMutationDetails(mutationContext, {
        command: 'worker',
        args,
        detached: true,
        phase: 'launch_worker',
      }),
    });
    const result = await launchHostedWorker(
      buildTangleWorkerEnv({
        authToken,
        sandboxExpiresAtMs: Date.now() + config.tangleTimeoutMs,
        deploymentSlug: config.deploymentSlug,
        environmentId,
        image: config.tangleImage,
        extraEnv: {
          SANDBOX_TIMEOUT_MS: String(config.tangleTimeoutMs),
        },
      }),
      async (env) => {
        const launchResult = await computeClient.runCommand({
          instanceId: machine.machineId,
          cmd: 'worker',
          args,
          env,
          detached: true,
          signal: AbortSignal.timeout(60_000),
        });
        launchedCommandId = launchResult.commandId;
        if (launchResult.exitCode !== null && launchResult.exitCode !== 0) {
          throw new Error(
            `Detached Tangle worker exited with code ${launchResult.exitCode}: ${launchResult.stderr ?? launchResult.stdout ?? 'no output'}`,
          );
        }
        await recordMutation({
          provider: 'tangle',
          operation: 'run_command',
          eventType: 'completed',
          instanceId: machine.machineId,
          message: `Detached worker launched for Tangle sandbox ${machine.machineId}.`,
          details: buildComputeProviderMutationDetails(mutationContext, {
            commandId: launchResult.commandId ?? null,
            exitCode: launchResult.exitCode,
          }),
        });
        return launchResult;
      },
    );

    return {
      machineId: machine.machineId,
      ...(result.commandId ? { sandboxCmdId: result.commandId } : {}),
    };
  } catch (error) {
    if (launchOptions.launchMode === 'task_standby') {
      await computeClient
        .enterStandby?.({
          instanceId: machine.machineId,
          commandId: launchedCommandId,
        })
        .catch((cleanupError) => {
          console.error(
            '[spawnTangleWorker] Failed to restore standby after resume failure',
            cleanupError,
          );
        });
    } else {
      await computeClient
        .destroyInstance({ instanceId: machine.machineId })
        .catch((cleanupError) => {
          console.error('[spawnTangleWorker] Cleanup failed', cleanupError);
        });
    }
    throw error;
  }
}
