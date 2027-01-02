import { buildBaseWorkerEnv } from './base';
import { buildWorkerContextEnv } from './context';
import type { BuildWorkerEnvOptions } from './types';

export function buildTangleWorkerEnv({
  authToken,
  sandboxExpiresAtMs,
  extraEnv,
  deploymentSlug,
  environmentId,
  image,
}: BuildWorkerEnvOptions & {
  deploymentSlug?: string;
  image?: string;
}): Record<string, string> {
  return {
    ...buildBaseWorkerEnv({
      authToken,
      sandboxExpiresAtMs,
      extraEnv,
      environmentId,
    }),
    ...buildWorkerContextEnv({
      provider: 'tangle',
      fingerprint: image,
      fingerprintKind: image ? 'base-image' : undefined,
      deploymentSlug,
      environmentId,
    }),
    HOME: '/home/agent',
  };
}
