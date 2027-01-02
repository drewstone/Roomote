import {
  decodeTangleSnapshotHandle,
  deriveTangleSandboxName,
  encodeTangleSnapshotHandle,
  TangleClient,
} from './tangle';

const { createMock, getMock, listMock, listSnapshotsMock, SandboxError } =
  vi.hoisted(() => {
    class SandboxError extends Error {
      public status: number;
      public catalogCode: string;
      public constructor(
        message: string,
        status = 500,
        catalogCode = 'INTERNAL',
      ) {
        super(message);
        this.status = status;
        this.catalogCode = catalogCode;
      }
    }

    return {
      createMock: vi.fn(),
      getMock: vi.fn(),
      listMock: vi.fn(),
      listSnapshotsMock: vi.fn(),
      SandboxError,
    };
  });

vi.mock('@tangle-network/sandbox', () => ({
  Sandbox: class {
    public create = createMock;
    public get = getMock;
    public list = listMock;
    public listSnapshots = listSnapshotsMock;
  },
  SandboxError,
}));

function createSandbox(overrides: Record<string, unknown> = {}) {
  const processHandle = {
    pid: 42,
    logs: async function* () {
      yield { type: 'stdout', data: 'hello', timestamp: Date.now() };
    },
    wait: vi.fn().mockResolvedValue(0),
    kill: vi.fn().mockResolvedValue(undefined),
    status: vi.fn().mockResolvedValue({ running: false, exitCode: 0 }),
  };

  return {
    id: 'sandbox-1',
    status: 'running',
    createdAt: new Date('2026-12-31T00:00:00.000Z'),
    lifetime: {
      maxSeconds: 120,
      startedAt: new Date(),
      endsAt: new Date(Date.now() + 120_000),
      source: 'sandbox',
    },
    refresh: vi.fn().mockResolvedValue(undefined),
    stop: vi.fn().mockResolvedValue(undefined),
    resume: vi.fn().mockResolvedValue(undefined),
    delete: vi.fn().mockResolvedValue({ outcome: 'destroyed' }),
    snapshot: vi.fn().mockResolvedValue({
      snapshotId: 'snap-1',
      createdAt: new Date(),
      tags: [],
    }),
    previewLinks: {
      create: vi.fn().mockResolvedValue({
        previewId: 'preview-1',
        url: 'https://sandbox-1-3000.tangle.sh',
      }),
      waitUntilReady: vi
        .fn()
        .mockRejectedValue(
          new Error(
            'waitUntilReady should not run before a server is listening',
          ),
        ),
    },
    process: {
      spawn: vi.fn().mockResolvedValue(processHandle),
      spawnExact: vi.fn().mockResolvedValue(processHandle),
      get: vi.fn().mockResolvedValue(processHandle),
    },
    fs: {
      uploadData: vi.fn().mockResolvedValue({ path: '/sandbox/test' }),
    },
    ...overrides,
  };
}

describe('TangleClient', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('creates a sandbox without the managed coding agent and exposes preview URLs', async () => {
    const sandbox = createSandbox();
    createMock.mockResolvedValue(sandbox);
    getMock.mockResolvedValue(sandbox);

    const client = new TangleClient({
      apiKey: 'sk-tan-test',
      timeoutMs: 120_000,
      memoryMiB: 4096,
    });

    await expect(
      client.createInstance({
        idempotencyKey: 'roomote-task-1',
        ports: [3000],
      }),
    ).resolves.toMatchObject({
      instanceId: 'sandbox-1',
      status: 'running',
      domains: { '3000': 'https://sandbox-1-3000.tangle.sh' },
    });

    expect(createMock).toHaveBeenCalledWith(
      expect.objectContaining({
        agent: false,
        environment: 'universal',
        runtime: 'firecracker',
        idempotencyKey: 'roomote-task-1',
        maxLifetimeSeconds: 120,
        resources: expect.objectContaining({ memoryMB: 4096, diskGB: 20 }),
      }),
      expect.objectContaining({ signal: undefined }),
    );
    expect(sandbox.previewLinks.create).toHaveBeenCalledWith(3000);
    expect(sandbox.previewLinks.waitUntilReady).not.toHaveBeenCalled();
  });

  it('runs commands through spawnExact and writes binary files', async () => {
    const sandbox = createSandbox();
    getMock.mockResolvedValue(sandbox);
    const client = new TangleClient({ apiKey: 'sk-tan-test' });

    await expect(
      client.runCommand({
        instanceId: 'sandbox-1',
        cmd: 'echo',
        args: ['hello'],
      }),
    ).resolves.toMatchObject({
      commandId: '42',
      exitCode: 0,
      stdout: 'hello',
    });
    expect(sandbox.process.spawnExact).toHaveBeenCalledWith(
      'echo',
      ['hello'],
      expect.objectContaining({ timeoutMs: 0 }),
    );

    await client.writeFiles({
      instanceId: 'sandbox-1',
      files: [{ path: '/sandbox/test', content: Buffer.from('test') }],
    });
    expect(sandbox.fs.uploadData).toHaveBeenCalledWith(
      '/sandbox/test',
      expect.any(Buffer),
    );
  });

  it('stops for standby and resumes the same sandbox', async () => {
    const sandbox = createSandbox();
    getMock.mockResolvedValue(sandbox);
    const client = new TangleClient({ apiKey: 'sk-tan-test' });

    await expect(
      client.enterStandby({ instanceId: 'sandbox-1', commandId: '42' }),
    ).resolves.toEqual({ resumeHandle: 'sandbox-1' });
    expect(sandbox.stop).toHaveBeenCalled();

    await expect(
      client.resumeFromStandby({ resumeHandle: 'sandbox-1', ports: [3000] }),
    ).resolves.toMatchObject({
      instanceId: 'sandbox-1',
      sourceSnapshotId: 'sandbox-1',
    });
    expect(sandbox.resume).toHaveBeenCalled();
  });

  it('encodes snapshot handles with the source sandbox id and restores from both ids', async () => {
    const sandbox = createSandbox();
    getMock.mockResolvedValue(sandbox);
    createMock.mockResolvedValue(createSandbox({ id: 'sandbox-2' }));
    const client = new TangleClient({ apiKey: 'sk-tan-test' });
    const onSnapshotCreated = vi.fn().mockResolvedValue(undefined);

    await expect(
      client.createSnapshot({
        instanceId: 'sandbox-1',
        onSnapshotCreated,
      }),
    ).resolves.toEqual({ snapshotId: 'tangle-snap:sandbox-1:snap-1' });
    expect(onSnapshotCreated).toHaveBeenCalledWith(
      'tangle-snap:sandbox-1:snap-1',
    );
    expect(sandbox.delete).toHaveBeenCalled();

    await client.resumeFromSnapshot({
      sourceSnapshotId: 'tangle-snap:sandbox-1:snap-1',
    });
    expect(createMock).toHaveBeenCalledWith(
      expect.objectContaining({
        fromSnapshot: 'snap-1',
        fromSandboxId: 'sandbox-1',
        agent: false,
      }),
      expect.any(Object),
    );
  });

  it('treats a missing sandbox as stopped', async () => {
    getMock.mockResolvedValue(null);
    const client = new TangleClient({ apiKey: 'sk-tan-test' });
    await expect(
      client.getInstanceStatus({ instanceId: 'missing' }),
    ).resolves.toEqual({ status: 'stopped' });
  });
});

describe('Tangle snapshot handles', () => {
  it('round-trips sandbox and snapshot ids', () => {
    const handle = encodeTangleSnapshotHandle('sandbox-1', 'snap-1');
    expect(decodeTangleSnapshotHandle(handle)).toEqual({
      sandboxId: 'sandbox-1',
      snapshotId: 'snap-1',
    });
  });

  it('derives a stable sandbox name from an idempotency key', () => {
    expect(deriveTangleSandboxName('roomote-task-1')).toBe(
      deriveTangleSandboxName('roomote-task-1'),
    );
    expect(deriveTangleSandboxName('roomote-task-1')).toMatch(
      /^roomote-[0-9a-f]{32}$/,
    );
  });
});
