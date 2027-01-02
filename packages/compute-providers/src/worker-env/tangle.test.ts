import { buildTangleWorkerEnv } from './tangle';

describe('buildTangleWorkerEnv', () => {
  it('builds Tangle worker context without exposing provider credentials', () => {
    const env = buildTangleWorkerEnv({
      authToken: 'worker-auth-token',
      image: 'universal',
      deploymentSlug: 'roomote',
      environmentId: 'env_123',
    });

    expect(env).toMatchObject({
      ROOMOTE_WORKER_COMPUTE_PROVIDER: 'tangle',
      ROOMOTE_WORKER_COMPUTE_FINGERPRINT: 'universal',
      ROOMOTE_WORKER_COMPUTE_FINGERPRINT_KIND: 'base-image',
      HOME: '/home/agent',
    });
    expect(JSON.stringify(env)).not.toContain('TANGLE_API_KEY');
    expect(JSON.stringify(env)).not.toContain('sk-tan-');
  });
});
