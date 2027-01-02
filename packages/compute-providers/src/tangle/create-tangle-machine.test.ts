import { getWorkerRelease } from '../sandbox/worker-release-cache';

import { createTangleMachine } from './create-tangle-machine';

vi.mock('../sandbox/worker-release-cache', () => ({
  getWorkerRelease: vi.fn(),
}));

vi.mock('../sandbox/bootstrap-files', () => ({
  loadSandboxBootstrapFiles: vi.fn(() => ({
    files: [
      {
        path: '/tmp/roomote-bootstrap/install-worker.sh',
        content: Buffer.from('install'),
      },
    ],
    ignoredFiles: [],
    localDir: '/tmp',
  })),
}));

const mockGetWorkerRelease = vi.mocked(getWorkerRelease);

describe('createTangleMachine', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('reconnects task standby without reinstalling the shipped runtime', async () => {
    const resumeFromStandby = vi.fn().mockResolvedValue({
      instanceId: 'sandbox-standby',
      sourceSnapshotId: 'sandbox-standby',
      domains: {},
    });
    const writeFiles = vi.fn();
    const runCommand = vi.fn();

    const machine = await createTangleMachine({
      tangleApiKey: 'sk-tan-test',
      launchMode: 'task_standby',
      resumeHandle: 'sandbox-standby',
      computeClient: {
        vendor: 'tangle',
        createInstance: vi.fn(),
        resumeFromStandby,
        resumeFromSnapshot: vi.fn(),
        writeFiles,
        runCommand,
        getInstanceDomains: vi.fn(),
        destroyInstance: vi.fn(),
        enterStandby: vi.fn(),
      },
    });

    expect(resumeFromStandby).toHaveBeenCalledWith(
      expect.objectContaining({ resumeHandle: 'sandbox-standby' }),
    );
    expect(mockGetWorkerRelease).not.toHaveBeenCalled();
    expect(writeFiles).not.toHaveBeenCalled();
    expect(runCommand).not.toHaveBeenCalled();
    expect(machine.machineId).toBe('sandbox-standby');
  });

  it('forwards the stable provisioning key to fresh sandbox creation', async () => {
    mockGetWorkerRelease.mockResolvedValue({
      archive: Buffer.from('worker'),
      tag: 'worker-vtest',
      version: 'test',
    });
    const createInstance = vi.fn().mockResolvedValue({
      instanceId: 'sandbox-fresh',
      domains: {},
    });
    const runCommand = vi.fn().mockResolvedValue({ exitCode: 0 });

    await createTangleMachine({
      tangleApiKey: 'sk-tan-test',
      idempotencyKey: 'roomote-task-run:42',
      launchMode: 'fresh',
      computeClient: {
        vendor: 'tangle',
        createInstance,
        resumeFromStandby: vi.fn(),
        resumeFromSnapshot: vi.fn(),
        writeFiles: vi.fn(),
        runCommand,
        getInstanceDomains: vi.fn(),
        destroyInstance: vi.fn(),
        enterStandby: vi.fn(),
      },
    });

    expect(createInstance).toHaveBeenCalledWith(
      expect.objectContaining({ idempotencyKey: 'roomote-task-run:42' }),
    );
  });
});
