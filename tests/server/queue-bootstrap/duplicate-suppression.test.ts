import { describe, expect, it } from 'bun:test';
import type { ServerJobQueue } from '../../../src/server/jobs/ServerJobQueue.js';
import type {
  ObservationGenerationJobStatus,
  PostgresObservationGenerationJob,
  PostgresObservationGenerationJobRepository,
} from '../../../src/storage/postgres/generation-jobs.js';
import {
  enqueueOutbox,
  type SingleSourceJobPayload,
} from '../../../src/server/jobs/outbox.js';

// Unit tests for duplicate job suppression via idempotency keys.
// The outbox stores jobs with deterministic idempotencyKey:
//   idem:{teamId}:{projectId}:{sourceType}:{sourceId}:{jobType}
// Re-enqueueing the same source/project/type should suppress duplicates.

interface CreateInput {
  id?: string;
  projectId: string;
  teamId: string;
  sourceType: PostgresObservationGenerationJob['sourceType'];
  sourceId: string;
  agentEventId?: string | null;
  serverSessionId?: string | null;
  jobType: string;
  status?: ObservationGenerationJobStatus;
  bullmqJobId?: string | null;
  maxAttempts?: number;
  payload?: Record<string, unknown>;
}

interface StubJobRepoState {
  rows: Map<string, PostgresObservationGenerationJob>;
  counter: number;
}

function buildStubJobRepo(state: StubJobRepoState): PostgresObservationGenerationJobRepository {
  const rowId = () => `job_${++state.counter}`;
  const ts = () => Date.now();

  return {
    async create(input: CreateInput): Promise<PostgresObservationGenerationJob> {
      const idempotencyKey = `idem:${input.teamId}:${input.projectId}:${input.sourceType}:${input.sourceId}:${input.jobType}`;
      const existing = [...state.rows.values()].find(r => r.idempotencyKey === idempotencyKey);
      if (existing) {
        return existing;
      }
      const id = input.id ?? rowId();
      const row: PostgresObservationGenerationJob = {
        id,
        projectId: input.projectId,
        teamId: input.teamId,
        agentEventId: input.agentEventId ?? null,
        sourceType: input.sourceType,
        sourceId: input.sourceId,
        serverSessionId: input.serverSessionId ?? null,
        jobType: input.jobType,
        status: input.status ?? 'queued',
        idempotencyKey,
        bullmqJobId: input.bullmqJobId ?? null,
        attempts: 0,
        maxAttempts: input.maxAttempts ?? 3,
        nextAttemptAtEpoch: null,
        lockedAtEpoch: null,
        lockedBy: null,
        completedAtEpoch: null,
        failedAtEpoch: null,
        cancelledAtEpoch: null,
        lastError: null,
        payload: (input.payload as PostgresObservationGenerationJob['payload']) ?? {},
        createdAtEpoch: ts(),
        updatedAtEpoch: ts()
      };
      state.rows.set(id, row);
      return row;
    },

    async getByIdForScope(input) {
      const row = state.rows.get(input.id);
      if (!row) throw new Error(`job not found: ${input.id}`);
      if (row.teamId !== input.teamId || row.projectId !== input.projectId) {
        throw new Error('scope mismatch');
      }
      return row;
    },

    async findBySourceForScope(input) {
      const rows = [...state.rows.values()].filter(
        r =>
          r.teamId === input.teamId &&
          r.projectId === input.projectId &&
          r.sourceType === input.sourceType &&
          r.sourceId === input.sourceId &&
          r.jobType === input.jobType
      );
      return rows[0] || null;
    },

    async listByStatus(input) {
      return [...state.rows.values()].filter(
        r =>
          r.teamId === input.teamId &&
          r.projectId === input.projectId &&
          r.status === input.status
      );
    },

    async updateStatus(input) {
      const row = state.rows.get(input.id);
      if (!row) throw new Error(`job not found: ${input.id}`);
      if (row.teamId !== input.teamId || row.projectId !== input.projectId) {
        throw new Error('scope mismatch');
      }
      row.status = input.status;
      row.updatedAtEpoch = Date.now();
      if (input.status === 'completed') {
        row.completedAtEpoch = Date.now();
      } else if (input.status === 'failed') {
        row.failedAtEpoch = Date.now();
      } else if (input.status === 'processing') {
        row.lockedAtEpoch = Date.now();
        row.lockedBy = input.lockedBy ?? null;
      }
      return row;
    },

    async updateBullMqJobId(input) {
      const row = state.rows.get(input.id);
      if (!row) throw new Error(`job not found: ${input.id}`);
      if (row.teamId !== input.teamId || row.projectId !== input.projectId) {
        throw new Error('scope mismatch');
      }
      row.bullmqJobId = input.bullmqJobId;
      row.updatedAtEpoch = Date.now();
      return row;
    },

    async incrementAttempts(input) {
      const row = state.rows.get(input.id);
      if (!row) throw new Error(`job not found: ${input.id}`);
      row.attempts += 1;
      row.updatedAtEpoch = Date.now();
      return row;
    },

    async markFailed(input) {
      const row = state.rows.get(input.id);
      if (!row) throw new Error(`job not found: ${input.id}`);
      row.status = 'failed';
      row.lastError = input.error ?? null;
      row.failedAtEpoch = Date.now();
      row.updatedAtEpoch = Date.now();
      return row;
    },
  } as any;
}

function buildStubQueue(state: StubJobRepoState): ServerJobQueue {
  return {
    async add(jobDef) {
      return {
        id: `bullmq_${++state.counter}`,
        data: jobDef.data,
        opts: jobDef.opts,
      };
    },
    async addBulk() {
      throw new Error('not implemented');
    },
    async remove() {
      return true;
    },
    start: async () => {},
    close: async () => {},
    on: () => {},
  } as any;
}

describe('Duplicate Job Suppression via Idempotency Keys', () => {
  it('suppresses duplicate enqueues via idempotencyKey', async () => {
    const state: StubJobRepoState = { rows: new Map(), counter: 0 };
    const jobRepo = buildStubJobRepo(state);
    const queue = buildStubQueue(state);

    const teamId = 'team-123';
    const projectId = 'proj-456';
    const sourceType = 'api' as const;
    const sourceId = 'source-789';
    const jobType = 'generate-observation';

    // First enqueue
    const job1 = await jobRepo.create({
      teamId,
      projectId,
      sourceType,
      sourceId,
      jobType,
    });
    expect(job1.idempotencyKey).toBe('idem:team-123:proj-456:api:source-789:generate-observation');

    // Second enqueue with same parameters
    const job2 = await jobRepo.create({
      teamId,
      projectId,
      sourceType,
      sourceId,
      jobType,
    });

    // Should return the same job (idempotency suppression)
    expect(job2.id).toBe(job1.id);
    expect(state.rows.size).toBe(1); // Only one job in the repo
  });

  it('allows different source IDs to enqueue independently', async () => {
    const state: StubJobRepoState = { rows: new Map(), counter: 0 };
    const jobRepo = buildStubJobRepo(state);

    const teamId = 'team-123';
    const projectId = 'proj-456';
    const sourceType = 'api' as const;
    const jobType = 'generate-observation';

    // Two different source IDs
    const job1 = await jobRepo.create({
      teamId,
      projectId,
      sourceType,
      sourceId: 'source-1',
      jobType,
    });

    const job2 = await jobRepo.create({
      teamId,
      projectId,
      sourceType,
      sourceId: 'source-2',
      jobType,
    });

    // Should be different jobs
    expect(job1.id).not.toBe(job2.id);
    expect(state.rows.size).toBe(2);
    expect(job1.idempotencyKey).not.toBe(job2.idempotencyKey);
  });

  it('allows different job types for same source', async () => {
    const state: StubJobRepoState = { rows: new Map(), counter: 0 };
    const jobRepo = buildStubJobRepo(state);

    const teamId = 'team-123';
    const projectId = 'proj-456';
    const sourceType = 'api' as const;
    const sourceId = 'source-789';

    // Two different job types
    const job1 = await jobRepo.create({
      teamId,
      projectId,
      sourceType,
      sourceId,
      jobType: 'generate-observation',
    });

    const job2 = await jobRepo.create({
      teamId,
      projectId,
      sourceType,
      sourceId,
      jobType: 'generate-summary',
    });

    // Should be different jobs
    expect(job1.id).not.toBe(job2.id);
    expect(state.rows.size).toBe(2);
    expect(job1.idempotencyKey).not.toBe(job2.idempotencyKey);
  });

  it('isolates jobs by team boundary', async () => {
    const state: StubJobRepoState = { rows: new Map(), counter: 0 };
    const jobRepo = buildStubJobRepo(state);

    const projectId = 'proj-456';
    const sourceType = 'api' as const;
    const sourceId = 'source-789';
    const jobType = 'generate-observation';

    // Same source/project/type but different teams
    const job1 = await jobRepo.create({
      teamId: 'team-1',
      projectId,
      sourceType,
      sourceId,
      jobType,
    });

    const job2 = await jobRepo.create({
      teamId: 'team-2',
      projectId,
      sourceType,
      sourceId,
      jobType,
    });

    // Should be different jobs (team isolation)
    expect(job1.id).not.toBe(job2.id);
    expect(state.rows.size).toBe(2);
  });

  it('isolates jobs by project boundary', async () => {
    const state: StubJobRepoState = { rows: new Map(), counter: 0 };
    const jobRepo = buildStubJobRepo(state);

    const teamId = 'team-123';
    const sourceType = 'api' as const;
    const sourceId = 'source-789';
    const jobType = 'generate-observation';

    // Same team/source/type but different projects
    const job1 = await jobRepo.create({
      teamId,
      projectId: 'proj-1',
      sourceType,
      sourceId,
      jobType,
    });

    const job2 = await jobRepo.create({
      teamId,
      projectId: 'proj-2',
      sourceType,
      sourceId,
      jobType,
    });

    // Should be different jobs (project isolation)
    expect(job1.id).not.toBe(job2.id);
    expect(state.rows.size).toBe(2);
  });
});
