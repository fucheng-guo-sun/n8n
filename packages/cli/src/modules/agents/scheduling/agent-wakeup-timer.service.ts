import type { AgentWakeupTimerDto } from '@n8n/api-types';
import {
	LockAcquisitionTimeoutError,
	LockNamespace,
	LockService,
	Logger,
} from '@n8n/backend-common';
import { GlobalConfig } from '@n8n/config';
import { ScheduledJobMisfirePolicy } from '@n8n/constants';
import { UserRepository, type User } from '@n8n/db';
import { OnLeaderStepdown, OnLeaderTakeover, OnShutdown } from '@n8n/decorators';
import { Container, Service } from '@n8n/di';
import { OperationalError, UnexpectedError, UserError } from '@n8n/errors';
import { InstanceSettings, ScheduledTaskManager, type ScheduledTaskGroup } from 'n8n-core';
import { randomUUID } from 'node:crypto';

import { userHasScopes } from '@/permissions.ee/check-access';
import {
	AgentSessionScheduledJobOwner,
	standaloneWakeupOwnerId,
} from '@/scheduling/agent-session-scheduled-job-owner';
import { DurableJobProvisioner } from '@/scheduling/durable-job-provisioner';

import { AgentConversationStateService } from '../agent-conversation-state.service';
import type { ExecuteForWakeConfig } from '../agent-execution-orchestrator.service';
import { AgentExecutionUpdateBroadcaster } from '../agent-execution-update-broadcaster';
import { AgentMessageQueueService } from '../agent-message-queue.service';
import { hashAgentSandboxPrincipal, isAgentSandboxPrincipalHash } from '../agent-sandbox-principal';
import type { AgentWakeupTimer, AgentWakeupTimerMode } from '../entities/agent-wakeup-timer.entity';
import { ChatIntegrationRegistry } from '../integrations/agent-chat-integration';
import { AgentExecutionThreadRepository } from '../repositories/agent-execution-thread.repository';
import { AgentMessageQueueRepository } from '../repositories/agent-message-queue.repository';
import {
	AgentWakeupTimerRepository,
	type AgentWakeupTimerListFilter,
	type UpdateAgentWakeupTimerInput,
} from '../repositories/agent-wakeup-timer.repository';
import { AgentRepository } from '../repositories/agent.repository';
import { canUseSystemAgent } from '../system-agents/system-agent-access';
import { SystemAgentExecutionService } from '../system-agents/system-agent-execution.service';
import { SystemAgentRegistry } from '../system-agents/system-agent-registry';
import {
	integrationTypeFromMemoryResourceId,
	userIdFromDraftChatMemoryResourceId,
	userIdFromProductionChatMemoryResourceId,
	userIdFromSystemChatMemoryResourceId,
} from '../utils/agent-memory-scope';
import { N8N_CHAT_PRODUCTION_SOURCE } from '../utils/agent-thread-access';
import {
	AGENT_WAKEUP_TIMER_TASK_TYPE,
	agentWakeupTimerJobName,
	type AgentWakeupTimerJobPayload,
} from './agent-wakeup-timer-job';

export const WAKEUP_MIN_DELAY_MS = 10_000;
export const WAKEUP_MAX_DELAY_MS = 30 * 24 * 60 * 60 * 1000;
export const MAX_PENDING_WAKEUPS_PER_THREAD = 10;
export const MAX_PENDING_WAKEUPS_PER_AGENT = 100;
export const WAKEUP_REASON_MAX_CHARS = 1000;
export const WAKEUP_METADATA_MAX_BYTES = 4096;

const WAKEUP_TIMER_GROUP_TYPE = 'agent-wakeup-timer';
const FALLBACK_BUSY_RETRY_MS = 15_000;
const WAKE_LOCK_WAIT_MS = 250;
const WAKE_LOCK_TTL_MS = 30_000;

export interface ScheduleWakeupParams {
	threadId: string | null;
	agentId: string;
	projectId: string;
	resourceId: string;
	principalHash: string | null;
	executionId: string | null;
	wakeAt: Date;
	reason: string;
	mode?: AgentWakeupTimerMode;
	metadata?: Record<string, unknown> | null;
}

export interface ListWakeupsParams extends AgentWakeupTimerListFilter {
	includeHidden?: boolean;
}

export type WakeupFireOutcome = 'dispatched' | 'stale' | 'duplicate';

export function toAgentWakeupTimerDto(timer: AgentWakeupTimer): AgentWakeupTimerDto {
	return {
		id: timer.id,
		agentId: timer.agentId,
		projectId: timer.projectId,
		threadId: timer.threadId,
		wakeAt: timer.wakeAt.toISOString(),
		reason: timer.reason,
		mode: timer.mode,
		status: timer.status,
		metadata: timer.metadata ?? null,
		firedAt: timer.firedAt ? timer.firedAt.toISOString() : null,
		cancelledAt: timer.cancelledAt ? timer.cancelledAt.toISOString() : null,
		createdAt: timer.createdAt.toISOString(),
	};
}

export function wakeupTargetThreadId(
	timer: Pick<AgentWakeupTimer, 'id' | 'threadId' | 'mode'>,
): string {
	return timer.mode === 'new_session' || !timer.threadId ? `wakeup-${timer.id}` : timer.threadId;
}

function ownerIdFor(timer: Pick<AgentWakeupTimer, 'threadId' | 'agentId'>): string {
	return timer.threadId ?? standaloneWakeupOwnerId(timer.agentId);
}

function validateWakeAt(wakeAt: Date): void {
	const now = Date.now();
	const wakeMs = wakeAt.getTime();
	if (!Number.isFinite(wakeMs)) {
		throw new UserError('Wake time must be a valid timestamp.');
	}
	const delayMs = wakeMs - now;
	if (delayMs < WAKEUP_MIN_DELAY_MS) {
		throw new UserError(
			`Wake time must be at least ${Math.ceil(WAKEUP_MIN_DELAY_MS / 1000)} seconds in the future.`,
		);
	}
	if (delayMs > WAKEUP_MAX_DELAY_MS) {
		throw new UserError('Wake time cannot be more than 30 days in the future.');
	}
}

function validateReason(rawReason: string): string {
	const reason = rawReason.trim();
	if (!reason) {
		throw new UserError('Wakeup reason must not be empty.');
	}
	if (reason.length > WAKEUP_REASON_MAX_CHARS) {
		throw new UserError(`Wakeup reason must not exceed ${WAKEUP_REASON_MAX_CHARS} characters.`);
	}
	return reason;
}

function validateMetadata(
	metadata: Record<string, unknown> | null | undefined,
): Record<string, unknown> | null {
	if (metadata === undefined || metadata === null) return null;
	if (typeof metadata !== 'object' || Array.isArray(metadata)) {
		throw new UserError('Wakeup metadata must be a JSON object.');
	}
	let serialized: string;
	try {
		serialized = JSON.stringify(metadata);
	} catch {
		throw new UserError('Wakeup metadata must be JSON-serializable.');
	}
	if (Buffer.byteLength(serialized, 'utf8') > WAKEUP_METADATA_MAX_BYTES) {
		throw new UserError(`Wakeup metadata must not exceed ${WAKEUP_METADATA_MAX_BYTES} bytes.`);
	}
	return metadata;
}

export function formatWakeupTimerMessage(
	timer: Pick<AgentWakeupTimer, 'id' | 'wakeAt' | 'reason' | 'mode'>,
): string {
	if (timer.mode === 'new_session') {
		return [
			'<wakeup-timer>',
			'This new session was started by a scheduled follow-up.',
			`Objective: ${timer.reason}`,
			'Carry out the requested task or follow up with the user in plain language without mentioning internal timer IDs or raw UTC timestamps.',
			'</wakeup-timer>',
		].join('\n');
	}
	return [
		'<wakeup-timer>',
		'Your scheduled follow-up has fired.',
		`Reason: ${timer.reason}`,
		'Continue your task or follow up with the user in plain language without mentioning internal timer IDs or raw UTC timestamps.',
		'</wakeup-timer>',
	].join('\n');
}

function wakeupTaskGroup(ownerId: string): ScheduledTaskGroup {
	return { type: WAKEUP_TIMER_GROUP_TYPE, id: ownerId };
}

@Service()
export class AgentWakeupTimerService {
	constructor(
		private readonly logger: Logger,
		private readonly globalConfig: GlobalConfig,
		private readonly timerRepository: AgentWakeupTimerRepository,
		private readonly provisioner: DurableJobProvisioner,
		private readonly owner: AgentSessionScheduledJobOwner,
		private readonly updates: AgentExecutionUpdateBroadcaster,
		private readonly messageQueue: AgentMessageQueueService,
		private readonly agentRepository: AgentRepository,
		private readonly threadRepository: AgentExecutionThreadRepository,
		private readonly userRepository: UserRepository,
		private readonly integrationRegistry: ChatIntegrationRegistry,
		private readonly systemAgents: SystemAgentRegistry,
		private readonly systemAgentExecution: SystemAgentExecutionService,
		private readonly scheduledTaskManager: ScheduledTaskManager,
		private readonly instanceSettings: InstanceSettings,
	) {
		this.logger = this.logger.scoped('agents');
	}

	async scheduleWakeup(params: ScheduleWakeupParams): Promise<AgentWakeupTimer> {
		const mode: AgentWakeupTimerMode =
			params.mode ?? (params.threadId ? 'same_session' : 'new_session');
		if (mode === 'same_session' && !params.threadId) {
			throw new UserError('A threadId is required for same_session wakeups.');
		}

		if (params.threadId && (await this.threadRepository.isScheduleTest(params.threadId))) {
			throw new UserError('Wakeup timers are not available inside schedule test sessions.');
		}

		validateWakeAt(params.wakeAt);
		const reason = validateReason(params.reason);
		const metadata = validateMetadata(params.metadata);

		if (params.threadId) {
			const pendingCount = await this.timerRepository.countPendingByThread(params.threadId);
			if (pendingCount >= MAX_PENDING_WAKEUPS_PER_THREAD) {
				throw new UserError(
					`This session already has ${MAX_PENDING_WAKEUPS_PER_THREAD} pending wakeup timers. Cancel one before scheduling another.`,
				);
			}
		}

		const agentPendingCount = await this.timerRepository.countPendingByAgent(params.agentId);
		if (agentPendingCount >= MAX_PENDING_WAKEUPS_PER_AGENT) {
			throw new UserError(
				`This agent already has ${MAX_PENDING_WAKEUPS_PER_AGENT} pending wakeup timers. Cancel one before scheduling another.`,
			);
		}

		const timer = await this.timerRepository.create({
			id: randomUUID(),
			threadId: params.threadId,
			agentId: params.agentId,
			projectId: params.projectId,
			resourceId: params.resourceId,
			principalHash: params.principalHash,
			executionId: params.executionId,
			wakeAt: params.wakeAt,
			reason,
			mode,
			metadata,
		});

		try {
			await this.scheduleExecution(timer);
		} catch (error) {
			await this.timerRepository.cancelById(timer.id, timer.threadId, new Date());
			throw error;
		}

		if (timer.threadId) {
			this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
		}
		return timer;
	}

	async listWakeups(params: ListWakeupsParams): Promise<AgentWakeupTimer[]> {
		const timers = await this.timerRepository.findByFilter(params);
		if (params.includeHidden) return timers;
		return timers.filter((timer) => timer.metadata?.hidden !== true);
	}

	async listPendingForThread(threadId: string): Promise<AgentWakeupTimer[]> {
		return await this.timerRepository.findPendingByThread(threadId);
	}

	async findPendingThreadIdsByProject(projectId: string): Promise<string[]> {
		return await this.timerRepository.findPendingThreadIdsByProject(projectId);
	}

	async updateWakeup(
		projectId: string,
		agentId: string,
		timerId: string,
		patch: UpdateAgentWakeupTimerInput,
	): Promise<AgentWakeupTimer | null> {
		const validated: UpdateAgentWakeupTimerInput = {};
		if (patch.wakeAt !== undefined) {
			validateWakeAt(patch.wakeAt);
			validated.wakeAt = patch.wakeAt;
		}
		if (patch.reason !== undefined) {
			validated.reason = validateReason(patch.reason);
		}
		if (patch.metadata !== undefined) {
			validated.metadata = validateMetadata(patch.metadata);
		}

		const updated = await this.timerRepository.updatePending(
			timerId,
			projectId,
			agentId,
			validated,
		);
		if (!updated) return null;

		if (validated.wakeAt !== undefined) {
			await this.scheduleExecution(updated);
		}
		if (updated.threadId) {
			this.notifyThreadUpdated(
				updated.projectId,
				updated.agentId,
				updated.threadId,
				updated.executionId,
			);
		}
		return updated;
	}

	async cancelWakeup(timerId: string, threadId: string): Promise<boolean> {
		const existing = await this.timerRepository.findById(timerId);
		const cancelled = await this.timerRepository.cancelById(timerId, threadId, new Date());
		if (!cancelled) return false;

		this.scheduledTaskManager.deregisterTarget(wakeupTaskGroup(threadId), timerId);
		await this.deprovisionTimerSafely(threadId, timerId);

		if (existing?.threadId) {
			this.notifyThreadUpdated(
				existing.projectId,
				existing.agentId,
				existing.threadId,
				existing.executionId,
			);
		}
		return true;
	}

	async cancelWakeupForAgent(
		projectId: string,
		agentId: string,
		timerId: string,
	): Promise<boolean> {
		const existing = await this.timerRepository.findByIdForAgent(timerId, projectId, agentId);
		if (!existing) return false;

		const cancelled = await this.timerRepository.cancelByIdForAgent(
			timerId,
			projectId,
			agentId,
			new Date(),
		);
		if (!cancelled) return false;

		const ownerId = ownerIdFor(existing);
		this.scheduledTaskManager.deregisterTarget(wakeupTaskGroup(ownerId), timerId);
		await this.deprovisionTimerSafely(ownerId, timerId);

		if (existing.threadId) {
			this.notifyThreadUpdated(
				existing.projectId,
				existing.agentId,
				existing.threadId,
				existing.executionId,
			);
		}
		return true;
	}

	async cancelAllForThread(
		threadId: string,
		scope?: { projectId: string; agentId: string },
	): Promise<number> {
		const cancelledIds = await this.timerRepository.cancelAllPendingForThread(threadId, new Date());
		this.scheduledTaskManager.deregisterGroup(wakeupTaskGroup(threadId));
		await this.deprovisionThreadSafely(threadId);

		if (cancelledIds.length > 0 && scope) {
			this.notifyThreadUpdated(scope.projectId, scope.agentId, threadId, null);
		}
		return cancelledIds.length;
	}

	/**
	 * Cancels pending wakeup timers for an agent (all, or published-only on unpublish),
	 * deregistering in-memory tasks and deprovisioning durable scheduler jobs.
	 */
	async cancelAllForAgent(agentId: string, options?: { publishedOnly?: boolean }): Promise<number> {
		const cancelled = await this.timerRepository.cancelAllPendingForAgent(
			agentId,
			new Date(),
			options,
		);
		const notifiedThreads = new Set<string>();
		for (const timer of cancelled) {
			const ownerId = ownerIdFor(timer);
			this.scheduledTaskManager.deregisterTarget(wakeupTaskGroup(ownerId), timer.id);
			await this.deprovisionTimerSafely(ownerId, timer.id);
			if (timer.threadId && !notifiedThreads.has(timer.threadId)) {
				notifiedThreads.add(timer.threadId);
				this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
			}
		}
		if (!options?.publishedOnly) {
			const standaloneOwner = standaloneWakeupOwnerId(agentId);
			this.scheduledTaskManager.deregisterGroup(wakeupTaskGroup(standaloneOwner));
			await this.deprovisionThreadSafely(standaloneOwner);
		}
		return cancelled.length;
	}

	/**
	 * Clears in-process scheduled tasks and durable scheduler jobs for a thread whose DB
	 * rows were already removed by cascade delete.
	 */
	async cleanupDeletedThread(threadId: string, _knownTimerIds?: string[]): Promise<void> {
		this.scheduledTaskManager.deregisterGroup(wakeupTaskGroup(threadId));
		await this.deprovisionThreadSafely(threadId);
	}

	@OnLeaderTakeover()
	async onLeaderTakeover(): Promise<void> {
		await this.rearmPendingLocalTimers();
	}

	@OnLeaderStepdown()
	@OnShutdown()
	stopAllLocalTimers(): void {
		this.scheduledTaskManager.deregisterGroups(WAKEUP_TIMER_GROUP_TYPE);
	}

	/**
	 * Re-arms pending DB wakeup timers on the leader after a process restart or
	 * leader takeover when the durable scheduler is disabled.
	 */
	async rearmPendingLocalTimers(): Promise<void> {
		if (this.isDurableSchedulerEnabled() || !this.instanceSettings.isLeader) return;
		try {
			const pending = await this.timerRepository.findAllPending();
			for (const timer of pending) {
				if (timer.wakeAt.getTime() <= Date.now()) {
					this.triggerLocalFire(timer);
				} else {
					this.scheduleLocalTimer(timer);
				}
			}
		} catch (error) {
			this.logger.warn('Failed to re-arm pending fallback wakeup timers at startup', {
				error: error instanceof Error ? error.message : String(error),
			});
		}
	}

	async handleScheduledFire(timerId: string): Promise<WakeupFireOutcome> {
		const timer = await this.timerRepository.findById(timerId);
		if (!timer || timer.status !== 'pending') {
			return 'stale';
		}

		const ownerId = ownerIdFor(timer);
		this.scheduledTaskManager.deregisterTarget(wakeupTaskGroup(ownerId), timer.id);

		const now = new Date();
		if (timer.wakeAt.getTime() > now.getTime()) {
			if (!this.isDurableSchedulerEnabled()) {
				this.scheduleLocalTimer(timer);
			}
			return 'duplicate';
		}

		if (timer.threadId !== null) {
			const thread = await this.threadRepository.findOneBy({ id: timer.threadId });
			if (!thread) {
				this.logger.debug('Dropping wakeup timer for deleted thread', {
					timerId: timer.id,
					threadId: timer.threadId,
				});
				await this.timerRepository.cancelById(timer.id, timer.threadId, now);
				return 'stale';
			}
		}

		// Dispatch before marking the timer fired so transient failures remain
		// retryable. Queue-backed paths use a deterministic messageId, making retries
		// idempotent; one-off durable jobs retire themselves without deprovisioning.
		const outcome = await this.dispatchWakeTurn(timer);
		if (outcome === 'stale') {
			await this.timerRepository.cancelById(timer.id, timer.threadId, new Date());
			if (timer.threadId) {
				this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
			}
			return 'stale';
		}

		const claimed = await this.timerRepository.claimForFire(timer.id, now);
		if (timer.threadId) {
			this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
		}
		return claimed ? 'dispatched' : 'duplicate';
	}

	private isDurableSchedulerEnabled(): boolean {
		// oxlint-disable-next-line typescript/no-deprecated -- mirrors DurableScheduler activation
		return this.globalConfig.scheduler.enabled;
	}

	private async scheduleExecution(timer: AgentWakeupTimer): Promise<void> {
		const ownerId = ownerIdFor(timer);
		if (this.isDurableSchedulerEnabled()) {
			const payload: AgentWakeupTimerJobPayload = {
				timerId: timer.id,
				threadId: timer.threadId,
				agentId: timer.agentId,
			};
			await this.provisioner.provision({
				owner: this.owner.member(ownerId, timer.id),
				taskType: AGENT_WAKEUP_TIMER_TASK_TYPE,
				payload: { ...payload },
				desired: [
					{
						name: agentWakeupTimerJobName(timer.id),
						schedule: { kind: 'one_off', fireAt: timer.wakeAt },
						firstRunAt: timer.wakeAt,
					},
				],
				misfirePolicy: ScheduledJobMisfirePolicy.Coalesce,
			});
			return;
		}

		this.scheduleLocalTimer(timer);
	}

	private scheduleLocalTimer(timer: AgentWakeupTimer, fireAt: Date = timer.wakeAt): void {
		const group = wakeupTaskGroup(ownerIdFor(timer));
		this.scheduledTaskManager.deregisterTarget(group, timer.id);
		const registered = this.scheduledTaskManager.registerOnce(group, timer.id, fireAt, () => {
			this.triggerLocalFire(timer);
		});
		if (!registered && !this.instanceSettings.isLeader) {
			this.logger.debug('Skipped fallback wakeup timer registration on follower instance', {
				timerId: timer.id,
				threadId: timer.threadId,
			});
		}
	}

	private triggerLocalFire(timer: AgentWakeupTimer): void {
		void this.handleScheduledFire(timer.id).catch((error: unknown) => {
			if (
				error instanceof LockAcquisitionTimeoutError ||
				(error instanceof OperationalError && error.message.includes('deferring wakeup timer'))
			) {
				this.scheduleLocalTimer(timer, new Date(Date.now() + FALLBACK_BUSY_RETRY_MS));
				return;
			}
			this.logger.warn('Fallback wakeup timer fire failed', {
				timerId: timer.id,
				threadId: timer.threadId,
				error: error instanceof Error ? error.message : String(error),
			});
		});
	}

	private async deprovisionTimerSafely(ownerId: string, timerId: string): Promise<void> {
		if (!this.isDurableSchedulerEnabled()) return;
		try {
			await this.provisioner.deprovisionOwnerMember(this.owner.member(ownerId, timerId));
		} catch (error) {
			this.logger.warn('Failed to deprovision wakeup timer job', {
				ownerId,
				timerId,
				error: error instanceof Error ? error.message : String(error),
			});
		}
	}

	private async deprovisionThreadSafely(ownerId: string): Promise<void> {
		if (!this.isDurableSchedulerEnabled()) return;
		try {
			await this.provisioner.deprovisionOwner(this.owner.ref(ownerId));
		} catch (error) {
			this.logger.warn('Failed to deprovision thread wakeup timer jobs', {
				ownerId,
				error: error instanceof Error ? error.message : String(error),
			});
		}
	}

	private notifyThreadUpdated(
		projectId: string,
		agentId: string,
		threadId: string,
		executionId: string | null,
	): void {
		this.updates.notify({
			projectId,
			agentId,
			threadId,
			executionId: executionId ?? '',
		});
		this.updates.notifyBackgroundJobsUpdated(agentId, threadId);
	}

	private async dispatchWakeTurn(timer: AgentWakeupTimer): Promise<'dispatched' | 'stale'> {
		const isNewSession = timer.mode === 'new_session' || timer.threadId === null;
		const targetThreadId = wakeupTargetThreadId(timer);
		const sessionMode = isNewSession ? 'new' : 'existing';
		const message = formatWakeupTimerMessage(timer);
		const messageId = `wakeup-timer:${timer.id}`;

		const systemAgent = this.systemAgents.get(timer.agentId);
		if (systemAgent) {
			const userId = userIdFromSystemChatMemoryResourceId(timer.resourceId);
			const user = userId ? await this.userRepository.findByIdWithRole(userId) : null;
			if (!user || user.disabled) return 'stale';
			let projectId = timer.projectId;
			if (timer.threadId !== null) {
				const thread = await this.threadRepository.findOwnedById(
					systemAgent.agentId,
					user.id,
					timer.threadId,
				);
				if (!thread) return 'stale';
				projectId = thread.projectId;
			}
			if (!(await canUseSystemAgent(systemAgent, user, projectId))) {
				return 'stale';
			}

			if (isNewSession) {
				await this.systemAgentExecution.createThread({
					agentId: systemAgent.agentId,
					user,
					projectId,
					threadId: targetThreadId,
				});
			}

			await this.systemAgentExecution.sendMessage({
				agentId: systemAgent.agentId,
				user,
				threadId: targetThreadId,
				message,
				hidden: !isNewSession,
				messageId,
			});
			return 'dispatched';
		}

		const draftUserId = userIdFromDraftChatMemoryResourceId(timer.resourceId);
		if (draftUserId) {
			const user = await this.assertUserCanExecute(
				draftUserId,
				timer.projectId,
				timer.principalHash,
			);
			if (isNewSession) {
				await this.messageQueue.enqueue({
					agentId: timer.agentId,
					projectId: timer.projectId,
					threadId: targetThreadId,
					sessionMode: 'new',
					source: 'chat',
					payload: {
						kind: 'preview',
						userId: draftUserId,
						resourceId: timer.resourceId,
						message,
						hidden: false,
						messageId,
					},
				});
				return 'dispatched';
			}

			if (!timer.threadId) return 'stale';
			const { AgentExecutionService } = await import('../agent-execution.service.js');
			const { usable, previewChat } = await Container.get(
				AgentExecutionService,
			).classifyExistingDraftThread(timer.threadId, timer.projectId, timer.agentId, draftUserId);
			if (!usable) return 'stale';

			if (previewChat) {
				await this.messageQueue.enqueue({
					agentId: timer.agentId,
					projectId: timer.projectId,
					threadId: timer.threadId,
					sessionMode: 'existing',
					source: 'chat',
					payload: {
						kind: 'preview',
						userId: draftUserId,
						resourceId: timer.resourceId,
						message,
						hidden: true,
						messageId,
					},
				});
				return 'dispatched';
			}

			const principalHash =
				timer.principalHash && isAgentSandboxPrincipalHash(timer.principalHash)
					? timer.principalHash
					: hashAgentSandboxPrincipal({ type: 'n8n-user', userId: draftUserId });
			return await this.dispatchLockedOrchestratorWake(timer, targetThreadId, message, {
				type: 'draft',
				user,
				principalHash,
			});
		}

		const prodUserId = userIdFromProductionChatMemoryResourceId(timer.resourceId);
		if (prodUserId) {
			await this.assertUserCanExecute(prodUserId, timer.projectId, timer.principalHash);
			await this.messageQueue.enqueue({
				agentId: timer.agentId,
				projectId: timer.projectId,
				threadId: targetThreadId,
				sessionMode,
				source: N8N_CHAT_PRODUCTION_SOURCE,
				payload: {
					kind: 'n8n_chat',
					userId: prodUserId,
					resourceId: timer.resourceId,
					message,
					hidden: !isNewSession,
					messageId,
				},
			});
			return 'dispatched';
		}

		const integrationType = integrationTypeFromMemoryResourceId(timer.resourceId);
		if (
			integrationType &&
			this.integrationRegistry.get(integrationType) &&
			timer.principalHash &&
			isAgentSandboxPrincipalHash(timer.principalHash)
		) {
			return await this.dispatchLockedOrchestratorWake(timer, targetThreadId, message, {
				type: 'published',
				integrationType,
				principalHash: timer.principalHash,
			});
		}

		this.logger.warn('Unsupported wakeup timer resourceId; skipping wake dispatch', {
			timerId: timer.id,
			threadId: timer.threadId,
			resourceId: timer.resourceId,
		});
		return 'stale';
	}

	private async dispatchLockedOrchestratorWake(
		timer: AgentWakeupTimer,
		targetThreadId: string,
		message: string,
		identity: ExecuteForWakeConfig['identity'],
	): Promise<'dispatched' | 'stale'> {
		const agent = await this.agentRepository.findById(timer.agentId);
		if (!agent) return 'stale';

		const lockService = Container.get(LockService);
		const conversationState = Container.get(AgentConversationStateService);
		const queueRepository = Container.get(AgentMessageQueueRepository);
		const { AgentExecutionOrchestratorService } = await import(
			'../agent-execution-orchestrator.service.js'
		);
		const orchestrator = Container.get(AgentExecutionOrchestratorService);

		let outcome: 'dispatched' | 'stale' = 'dispatched';
		let started = false;
		await lockService.withLease(
			LockNamespace.KNOWN_LOCKS,
			`agent-background-wake:${targetThreadId}`,
			async (signal) => {
				const [state, hasQueued] = await Promise.all([
					conversationState.inspect(
						timer.agentId,
						targetThreadId,
						{},
						{ includeBackground: false },
					),
					queueRepository.hasItems(targetThreadId),
				]);
				if (state.running || state.suspendedCheckpoint !== null || hasQueued) {
					throw new OperationalError('Agent session is busy; deferring wakeup timer');
				}
				try {
					await orchestrator.executeForWake({
						agentId: agent.id,
						projectId: agent.projectId,
						message,
						memory: { threadId: targetThreadId, resourceId: timer.resourceId },
						abortSignal: signal,
						identity,
						...(timer.threadId && timer.threadId !== targetThreadId
							? { sourceThreadId: timer.threadId }
							: {}),
						onRuntimeStarted: () => {
							started = true;
						},
					});
				} catch (error) {
					// Once the runtime has started, retrying would repeat tool side effects.
					// Mark the timer fired and let the recorded execution capture the error.
					if (started) {
						this.logger.warn('Wakeup timer turn failed after runtime started; not retrying', {
							timerId: timer.id,
							threadId: targetThreadId,
							error: error instanceof Error ? error.message : String(error),
						});
						outcome = 'dispatched';
						return;
					}
					throw error;
				}
				outcome = 'dispatched';
			},
			{ waitTimeoutMs: WAKE_LOCK_WAIT_MS, leaseTtlMs: WAKE_LOCK_TTL_MS },
		);

		return outcome;
	}

	private async assertUserCanExecute(
		userId: string,
		projectId: string,
		principalHash: string | null,
	): Promise<User> {
		if (principalHash) {
			const expectedHash = hashAgentSandboxPrincipal({ type: 'n8n-user', userId });
			if (expectedHash !== principalHash) {
				throw new UnexpectedError('Wakeup timer identity does not match its principal');
			}
		}

		const user = await this.userRepository.findByIdWithRole(userId);
		if (!user || user.disabled) {
			throw new OperationalError('Wakeup timer user is no longer active');
		}
		if (!(await userHasScopes(user, ['agent:execute'], false, { projectId }))) {
			throw new OperationalError('Wakeup timer user can no longer execute this agent');
		}
		return user;
	}
}
