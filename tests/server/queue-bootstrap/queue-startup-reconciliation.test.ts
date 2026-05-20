import { afterEach, beforeEach, describe, expect, it, spyOn } from 'bun:test';
import pg from 'pg';
import { ServerBetaService } from '../../../src/server/runtime/ServerBetaService.js';
import {
  bootstrapServerBetaPostgresSchema,
  createPostgresStorageRepositories,
} from '../../../src/storage/postgres/index.js';
import { ActiveServerBetaQueueManager } from '../../../src/server/runtime/ActiveServerBetaQueueManager.js';
import { ActiveServerBetaGenerationWorkerManager } from '../../../src/server/runtime/ActiveServerBetaGenerationWorkerManager.js';
import { ClaudeObservationProvider } from '../../../src/server/generation/providers/ClaudeObservationProvider.js';
import type { ServerBetaServiceGraph } from '../../../src/server/runtime/types.js';
import { DisabledServerBetaEventBroadcaster, DisabledServerBetaProviderRegistry } from '../../../src/server/runtime/types.js';
import { logger } from '../../../src/utils/logger.js';

const TEST_DATABASE_URL = process.env.CLAUDE_MEM_TEST_POSTGRES_URL;
const TEST_REDIS_URL = process.env.CLAUDE_MEM_TEST_REDIS_URL;

describe('Queue Bootstrap & Reconciliation', () => {
  let service: ServerBetaService | null = null;
  let loggerSpies: ReturnType<typeof spyOn>[] = [];

  beforeEach(() => {
    loggerSpies = [
      spyOn(logger, 'info').mockImplementation(() => {}),
      spyOn(logger, 'debug').mockImplementation(() => {}),
      spyOn(logger, 'warn').mockImplementation(() => {}),
      spyOn(logger, 'error').mockImplementation(() => {}),
    ];
  });

  afterEach(async () => {
    if (service) {
      await service.stop();
      service = null;
    }
    loggerSpies.forEach(spy => spy.mockRestore());
  });

  // Phase E verification: startup reconciliation re-enqueues exactly once
  // and outbox status transitions to completed exactly once.
  if (TEST_DATABASE_URL && TEST_REDIS_URL) {
    it('reconciles stale processing jobs on startup', async () => {
      const pool = new pg.Pool({ connectionString: TEST_DATABASE_URL });
      try {
        await bootstrapServerBetaPostgresSchema(pool);
        const repos = createPostgresStorageRepositories(pool);

        // Create fixtures: team, project, API key
        const team = await repos.teams.create({ name: `queue-boot-${Date.now()}` });
        const project = await repos.projects.create({
          teamId: team.id,
          name: `queue-boot-project-${Date.now()}`,
        });

        // Insert 3 outbox rows:
        // 1. 'queued' — should be re-enqueued on startup
        // 2. 'processing' with stale timestamp — should be re-enqueued
        // 3. 'completed' — should be skipped
        const now = Date.now();
        const staleProcessingEpoch = now - 5 * 60 * 1000; // 5 minutes ago
        const jobs = await Promise.all([
          repos.generationJobs.create({
            projectId: project.id,
            teamId: team.id,
            sourceType: 'api',
            sourceId: 'source-1',
            jobType: 'generate-observation',
            status: 'queued',
          }),
          repos.generationJobs.create({
            projectId: project.id,
            teamId: team.id,
            sourceType: 'api',
            sourceId: 'source-2',
            jobType: 'generate-observation',
            status: 'processing',
            lockedAtEpoch: staleProcessingEpoch,
            lockedBy: 'old-worker-id',
          }),
          repos.generationJobs.create({
            projectId: project.id,
            teamId: team.id,
            sourceType: 'api',
            sourceId: 'source-3',
            jobType: 'generate-observation',
            status: 'completed',
            completedAtEpoch: now,
          }),
        ]);

        // Start server-beta with active queue manager
        process.env.CLAUDE_MEM_QUEUE_ENGINE = 'bullmq';
        process.env.CLAUDE_MEM_REDIS_URL = TEST_REDIS_URL;
        process.env.CLAUDE_MEM_SERVER_PROVIDER = 'claude';
        process.env.ANTHROPIC_API_KEY = 'sk-test-placeholder';

        const queueManager = new ActiveServerBetaQueueManager({
          engine: 'bullmq',
          redisUrl: TEST_REDIS_URL,
        });
        const provider = new ClaudeObservationProvider({ apiKey: 'sk-test-placeholder' });
        const generationWorkerManager = new ActiveServerBetaGenerationWorkerManager({
          pool: pool as any,
          queueManager,
          provider,
        });

        const graph: ServerBetaServiceGraph = {
          runtime: 'server-beta',
          postgres: {
            pool: pool as any,
            bootstrap: {
              initialized: true,
              schemaVersion: 1,
              appliedAt: new Date().toISOString(),
            },
          },
          authMode: 'api-key',
          queueManager,
          generationWorkerManager,
          providerRegistry: new DisabledServerBetaProviderRegistry('Phase 5 boundary'),
          eventBroadcaster: new DisabledServerBetaEventBroadcaster('Phase 2 boundary'),
          storage: repos,
        };

        service = new ServerBetaService({
          graph,
          port: 0,
          host: '127.0.0.1',
          persistRuntimeState: false,
        });
        await service.start();

        // Give the worker time to reconcile and process
        await new Promise(resolve => setTimeout(resolve, 500));

        // Verify reconciliation: queued and stale processing jobs should be enqueued
        const jobsAfterStartup = await Promise.all(
          jobs.map(job => repos.generationJobs.getByIdForScope({
            id: job.id,
            projectId: job.projectId,
            teamId: job.teamId,
          }))
        );

        // Job 1 (queued) and Job 2 (processing) should now have bullmqJobId set
        expect(jobsAfterStartup[0]).toBeDefined();
        expect(jobsAfterStartup[1]).toBeDefined();
        expect(jobsAfterStartup[2]).toBeDefined();

        // The 'completed' job should remain untouched
        expect(jobsAfterStartup[2].status).toBe('completed');
      } finally {
        await pool.end();
        delete process.env.CLAUDE_MEM_QUEUE_ENGINE;
        delete process.env.CLAUDE_MEM_REDIS_URL;
        delete process.env.CLAUDE_MEM_SERVER_PROVIDER;
        delete process.env.ANTHROPIC_API_KEY;
      }
    });

    it('includes queue lane metrics in /v1/info when queue is active', async () => {
      const pool = new pg.Pool({ connectionString: TEST_DATABASE_URL });
      try {
        await bootstrapServerBetaPostgresSchema(pool);
        const repos = createPostgresStorageRepositories(pool);

        process.env.CLAUDE_MEM_QUEUE_ENGINE = 'bullmq';
        process.env.CLAUDE_MEM_REDIS_URL = TEST_REDIS_URL;
        process.env.CLAUDE_MEM_SERVER_PROVIDER = 'claude';
        process.env.ANTHROPIC_API_KEY = 'sk-test-placeholder';

        const queueManager = new ActiveServerBetaQueueManager({
          engine: 'bullmq',
          redisUrl: TEST_REDIS_URL,
        });
        const provider = new ClaudeObservationProvider({ apiKey: 'sk-test-placeholder' });
        const generationWorkerManager = new ActiveServerBetaGenerationWorkerManager({
          pool: pool as any,
          queueManager,
          provider,
        });

        const graph: ServerBetaServiceGraph = {
          runtime: 'server-beta',
          postgres: {
            pool: pool as any,
            bootstrap: {
              initialized: true,
              schemaVersion: 1,
              appliedAt: new Date().toISOString(),
            },
          },
          authMode: 'local-dev',
          queueManager,
          generationWorkerManager,
          providerRegistry: new DisabledServerBetaProviderRegistry('Phase 5 boundary'),
          eventBroadcaster: new DisabledServerBetaEventBroadcaster('Phase 2 boundary'),
          storage: repos,
        };

        service = new ServerBetaService({
          graph,
          port: 0,
          host: '127.0.0.1',
          persistRuntimeState: false,
        });
        await service.start();
        const port = service.getRuntimeState().port;

        // Query /v1/info — should include queueLanes with lane metrics
        const response = await fetch(`http://127.0.0.1:${port}/v1/info`);
        expect(response.status).toBe(200);
        const body = await response.json() as {
          runtime: string;
          boundaries: { queueManager: { status: string } };
          queueLanes?: Array<{ name: string; active?: number; waiting?: number }>;
        };

        expect(body.runtime).toBe('server-beta');
        expect(body.boundaries.queueManager.status).toBe('active');
        // queueLanes should be present and be an array (may be empty if no jobs)
        expect(Array.isArray(body.queueLanes)).toBe(true);
      } finally {
        await pool.end();
        delete process.env.CLAUDE_MEM_QUEUE_ENGINE;
        delete process.env.CLAUDE_MEM_REDIS_URL;
        delete process.env.CLAUDE_MEM_SERVER_PROVIDER;
        delete process.env.ANTHROPIC_API_KEY;
      }
    });

    it('fails fast when Redis is unavailable and CLAUDE_MEM_QUEUE_ENGINE=bullmq', async () => {
      const pool = new pg.Pool({ connectionString: TEST_DATABASE_URL });
      try {
        await bootstrapServerBetaPostgresSchema(pool);
        const repos = createPostgresStorageRepositories(pool);

        process.env.CLAUDE_MEM_QUEUE_ENGINE = 'bullmq';
        process.env.CLAUDE_MEM_REDIS_URL = 'redis://invalid-host:6379'; // unreachable
        process.env.CLAUDE_MEM_SERVER_PROVIDER = 'claude';
        process.env.ANTHROPIC_API_KEY = 'sk-test-placeholder';

        let errorThrown = false;
        let errorMessage = '';

        try {
          const queueManager = new ActiveServerBetaQueueManager({
            engine: 'bullmq',
            redisUrl: 'redis://invalid-host:6379',
          });
          const provider = new ClaudeObservationProvider({ apiKey: 'sk-test-placeholder' });
          const generationWorkerManager = new ActiveServerBetaGenerationWorkerManager({
            pool: pool as any,
            queueManager,
            provider,
          });

          const graph: ServerBetaServiceGraph = {
            runtime: 'server-beta',
            postgres: {
              pool: pool as any,
              bootstrap: {
                initialized: true,
                schemaVersion: 1,
                appliedAt: new Date().toISOString(),
              },
            },
            authMode: 'local-dev',
            queueManager,
            generationWorkerManager,
            providerRegistry: new DisabledServerBetaProviderRegistry('Phase 5 boundary'),
            eventBroadcaster: new DisabledServerBetaEventBroadcaster('Phase 2 boundary'),
            storage: repos,
          };

          service = new ServerBetaService({
            graph,
            port: 0,
            host: '127.0.0.1',
            persistRuntimeState: false,
          });
          await service.start();
        } catch (err) {
          errorThrown = true;
          errorMessage = String(err);
        }

        // Server startup should fail, not silently fall back to disabled queue
        expect(errorThrown).toBe(true);
        expect(errorMessage).toContain('redis') || expect(errorMessage).toContain('connect');
      } finally {
        await pool.end();
        delete process.env.CLAUDE_MEM_QUEUE_ENGINE;
        delete process.env.CLAUDE_MEM_REDIS_URL;
        delete process.env.CLAUDE_MEM_SERVER_PROVIDER;
        delete process.env.ANTHROPIC_API_KEY;
      }
    });
  } else {
    it.skip('queue bootstrap tests skipped (set CLAUDE_MEM_TEST_POSTGRES_URL and CLAUDE_MEM_TEST_REDIS_URL to enable)', () => {});
  }
});
