import { BaseRepository, type OperationContext, TransactionRunner } from '@n8n/db';
import { Service } from '@n8n/di';
import { DataSource, In } from '@n8n/typeorm';

import { AgentWakeupTimer, type AgentWakeupTimerMode } from '../entities/agent-wakeup-timer.entity';

class AgentWakeupTimerTable extends BaseRepository<AgentWakeupTimer> {
	constructor(dataSource: DataSource, transactionRunner: TransactionRunner) {
		super(AgentWakeupTimer, dataSource.manager, transactionRunner);
	}
}

export interface CreateAgentWakeupTimerInput {
	id: string;
	threadId: string;
	agentId: string;
	projectId: string;
	resourceId: string;
	principalHash: string | null;
	executionId: string | null;
	wakeAt: Date;
	reason: string;
	mode?: AgentWakeupTimerMode;
}

export interface ThreadNextWakeup {
	nextWakeAt: Date;
	count: number;
}

@Service()
export class AgentWakeupTimerRepository {
	private readonly table: AgentWakeupTimerTable;

	constructor(
		dataSource: DataSource,
		private readonly transactionRunner: TransactionRunner,
	) {
		this.table = new AgentWakeupTimerTable(dataSource, transactionRunner);
	}

	async create(
		input: CreateAgentWakeupTimerInput,
		ctx: OperationContext = {},
	): Promise<AgentWakeupTimer> {
		const manager = this.table.managerFor(ctx);
		const entity = manager.create(AgentWakeupTimer, {
			...input,
			mode: input.mode ?? 'same_session',
			status: 'pending',
			firedAt: null,
			cancelledAt: null,
		});
		return await manager.save(AgentWakeupTimer, entity);
	}

	async findById(id: string, ctx: OperationContext = {}): Promise<AgentWakeupTimer | null> {
		return await this.table.managerFor(ctx).findOneBy(AgentWakeupTimer, { id });
	}

	async findPendingByThread(
		threadId: string,
		ctx: OperationContext = {},
	): Promise<AgentWakeupTimer[]> {
		return await this.table.managerFor(ctx).find(AgentWakeupTimer, {
			where: { threadId, status: 'pending' },
			order: { wakeAt: 'ASC', createdAt: 'ASC' },
		});
	}

	async countPendingByThread(threadId: string, ctx: OperationContext = {}): Promise<number> {
		return await this.table.managerFor(ctx).countBy(AgentWakeupTimer, {
			threadId,
			status: 'pending',
		});
	}

	async findNextPendingByThreadIds(
		threadIds: string[],
		ctx: OperationContext = {},
	): Promise<Map<string, ThreadNextWakeup>> {
		const result = new Map<string, ThreadNextWakeup>();
		if (threadIds.length === 0) return result;

		const rows = await this.table.managerFor(ctx).find(AgentWakeupTimer, {
			where: { threadId: In(threadIds), status: 'pending' },
			select: { threadId: true, wakeAt: true },
			order: { wakeAt: 'ASC' },
		});

		for (const row of rows) {
			const existing = result.get(row.threadId);
			if (!existing) {
				result.set(row.threadId, { nextWakeAt: row.wakeAt, count: 1 });
			} else {
				existing.count += 1;
				if (row.wakeAt.getTime() < existing.nextWakeAt.getTime()) {
					existing.nextWakeAt = row.wakeAt;
				}
			}
		}

		return result;
	}

	async findAllPending(ctx: OperationContext = {}): Promise<AgentWakeupTimer[]> {
		return await this.table.managerFor(ctx).find(AgentWakeupTimer, {
			where: { status: 'pending' },
			order: { wakeAt: 'ASC', createdAt: 'ASC' },
		});
	}

	async findPendingThreadIdsByProject(
		projectId: string,
		ctx: OperationContext = {},
	): Promise<string[]> {
		const rows = await this.table
			.managerFor(ctx)
			.createQueryBuilder(AgentWakeupTimer, 'timer')
			.select('DISTINCT timer.threadId', 'threadId')
			.where('timer.projectId = :projectId', { projectId })
			.andWhere('timer.status = :status', { status: 'pending' })
			.getRawMany<{ threadId: string }>();
		return rows.map((row) => row.threadId);
	}

	/**
	 * Atomically transitions a pending, due timer to `fired`. Returns `true` only
	 * for the first caller, preventing duplicate agent turns on retried delivery.
	 */
	async claimForFire(id: string, now: Date, ctx: OperationContext = {}): Promise<boolean> {
		const update = await this.table
			.managerFor(ctx)
			.createQueryBuilder()
			.update(AgentWakeupTimer)
			.set({ status: 'fired', firedAt: now })
			.where('id = :id', { id })
			.andWhere('status = :status', { status: 'pending' })
			.andWhere('wakeAt <= :now', { now })
			.execute();
		return (update.affected ?? 0) > 0;
	}

	async cancelById(
		id: string,
		threadId: string,
		now: Date,
		ctx: OperationContext = {},
	): Promise<boolean> {
		const update = await this.table
			.managerFor(ctx)
			.createQueryBuilder()
			.update(AgentWakeupTimer)
			.set({ status: 'cancelled', cancelledAt: now })
			.where('id = :id', { id })
			.andWhere('threadId = :threadId', { threadId })
			.andWhere('status = :status', { status: 'pending' })
			.execute();
		return (update.affected ?? 0) > 0;
	}

	/**
	 * Cancels all pending wakeup timers for a thread and returns only the timer
	 * ids that were actually transitioned from `pending` to `cancelled`.
	 */
	async cancelAllPendingForThread(
		threadId: string,
		now: Date,
		ctx: OperationContext = {},
	): Promise<string[]> {
		return await this.transactionRunner.run(ctx, async (txCtx) => {
			const pending = await this.findPendingByThread(threadId, txCtx);
			if (pending.length === 0) return [];

			const ids = pending.map((timer) => timer.id);
			const update = await this.table
				.managerFor(txCtx)
				.createQueryBuilder()
				.update(AgentWakeupTimer)
				.set({ status: 'cancelled', cancelledAt: now })
				.where('id IN (:...ids)', { ids })
				.andWhere('status = :status', { status: 'pending' })
				.execute();

			const affected = update.affected ?? 0;
			if (affected === 0) return [];
			if (affected === ids.length) return ids;

			const cancelled = await this.table.managerFor(txCtx).find(AgentWakeupTimer, {
				where: { id: In(ids), status: 'cancelled', cancelledAt: now },
				select: { id: true },
			});
			return cancelled.map((timer) => timer.id);
		});
	}
}
