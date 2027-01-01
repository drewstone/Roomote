import type { TaskRun } from '@roomote/db/server';
import { TaskPayloadKind } from '@roomote/types';

const mockCreateTangleMachine = vi.fn();
const mockRunCommand = vi.fn();
const mockDestroyInstance = vi.fn();
const mockEnterStandby = vi.fn();
const mockRecordMutation = vi.fn();
const mockUpdateTaskRunMachine = vi.fn();
const mockGetNamedPortsForTaskRun = vi.fn();
const mockStampTaskRunMilestone = vi.fn();
const mockCreateComputeProviderClient = vi.fn((_arg?: unknown) => ({
  runCommand: mockRunCommand,
  destroyInstance: mockDestroyInstance,
  enterStandby: mockEnterStandby,
}));
const mockFindTask = vi.fn();

vi.mock('@roomote/db/server', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@roomote/db/server')>();
  return {
    ...actual,
    db: {
      ...actual.db,
      query: {
        ...actual.db.query,
        tasks: { findFirst: (...args: unknown[]) => mockFindTask(...args) },
      },
      update: vi.fn(() => ({
        set: vi.fn(() => ({ where: vi.fn().mockResolvedValue(undefined) })),
      })),
    },
    createComputeProviderMutationEventRecorder: vi.fn(() => mockRecordMutation),
  };
});

vi.mock('@roomote/sdk/server', () => ({
  stampTaskRunMilestone: (...args: unknown[]) =>
    mockStampTaskRunMilestone(...args),
}));

vi.mock('@roomote/compute-providers', async (importOriginal) => {
  const actual =
    await importOriginal<typeof import('@roomote/compute-providers')>();
  return {
    ...actual,
    createTangleMachine: (...args: unknown[]) =>
      mockCreateTangleMachine(...args),
    createComputeProviderClient: (arg: unknown) =>
      mockCreateComputeProviderClient(arg),
    buildTangleWorkerEnv: vi.fn(() => ({ AUTH_TOKEN: 'auth-token' })),
  };
});

vi.mock('../../utils', () => ({
  getNamedPortsForTaskRun: (...args: unknown[]) =>
    mockGetNamedPortsForTaskRun(...args),
  shouldEnableAuthBypassForTaskRun: vi.fn(() => false),
  updateTaskRunMachine: (...args: unknown[]) =>
    mockUpdateTaskRunMachine(...args),
}));

vi.mock('../../sandbox-oidc', () => ({
  primeEnvironmentOidcForMachine: vi.fn(),
}));

const { spawnTangleWorker } = await import('../spawn-tangle-worker');

describe('spawnTangleWorker', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockGetNamedPortsForTaskRun.mockResolvedValue({
      namedPorts: [],
      environmentSnapshotId: undefined,
      environmentConfig: undefined,
    });
    mockCreateTangleMachine.mockResolvedValue({
      machineId: 'sandbox-standby',
      sourceSnapshotId: 'sandbox-standby',
      proxyPorts: {},
      domain: vi.fn(),
    });
    mockRunCommand.mockResolvedValue({
      exitCode: null,
      commandId: '42',
    });
    mockEnterStandby.mockResolvedValue({
      resumeHandle: 'sandbox-standby',
    });
    mockFindTask.mockResolvedValue({ workflow: 'standard' });
  });

  it('reconnects SnapshotResume runs using task standby mode', async () => {
    await spawnTangleWorker(
      {
        id: 321,
        taskId: 'task-321',
        vendor: 'tangle',
        payloadKind: TaskPayloadKind.SnapshotResume,
        sourceSnapshotId: 'sandbox-standby',
        payload: { repo: 'test/repo' },
      } as TaskRun,
      'auth-token',
      {
        tangleApiKey: 'sk-tan-test',
        tangleTimeoutMs: 5 * 60 * 60 * 1_000,
      },
    );

    expect(mockCreateTangleMachine).toHaveBeenCalledWith(
      expect.objectContaining({
        idempotencyKey: 'roomote-task-task-321',
        launchMode: 'task_standby',
        resumeHandle: 'sandbox-standby',
      }),
    );
    expect(mockRunCommand).toHaveBeenCalledWith(
      expect.objectContaining({
        instanceId: 'sandbox-standby',
        cmd: 'worker',
        args: ['resume', '321'],
        detached: true,
      }),
    );
  });

  it('restores SnapshotResume runs from an encoded snapshot handle', async () => {
    mockCreateTangleMachine.mockResolvedValue({
      machineId: 'sandbox-restored',
      sourceSnapshotId: 'tangle-snap:sandbox-1:snap-1',
      proxyPorts: {},
      domain: vi.fn(),
    });

    await spawnTangleWorker(
      {
        id: 322,
        taskId: 'task-322',
        vendor: 'tangle',
        payloadKind: TaskPayloadKind.SnapshotResume,
        sourceSnapshotId: 'tangle-snap:sandbox-1:snap-1',
        payload: { repo: 'test/repo' },
      } as TaskRun,
      'auth-token',
      {
        tangleApiKey: 'sk-tan-test',
        tangleTimeoutMs: 5 * 60 * 60 * 1_000,
      },
    );

    expect(mockCreateTangleMachine).toHaveBeenCalledWith(
      expect.objectContaining({
        launchMode: 'task_snapshot',
        sourceSnapshotId: 'tangle-snap:sandbox-1:snap-1',
      }),
    );
  });
});
