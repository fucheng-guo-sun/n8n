import { LockNamespace, LockService, Logger } from '@n8n/backend-common';
import { GlobalConfig } from '@n8n/config';
import { ScheduledJobMisfirePolicy } from '@n8n/constants';
import { UserRepository, type User } from '@n8n/db';
import { Container, Service } from '@n8n/di';
import { OperationalError, UnexpectedError, UserError } from '@n8n/errors';
import { ScheduledTaskManager, type ScheduledTaskGroup } from 'n8n-core';
import { randomUUID } from 'node:crypto';

import { userHasScopes } from '@/permissions.ee/check-access';
import { AgentSessionScheduledJobOwner } from '@/scheduling/agent-session-scheduled-job-owner';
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
import { AgentWakeupTimerRepository } from '../repositories/agent-wakeup-timer.repository';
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
export const WAKEUP_REASON_MAX_CHARS = 1000;

const WAKEUP_TIMER_GROUP_TYPE = 'agent-wakeup-timer';
const FALLBACK_BUSY_RETRY_MS = 15_000;
const WAKE_LOCK_WAIT_MS = 250;
const WAKE_LOCK_TTL_MS = 30_000;

export interface ScheduleWakeupParams {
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

export type WakeupFireOutcome = 'dispatched' | 'stale' | 'duplicate';

export function wakeupTargetThreadId(
	timer: Pick<AgentWakeupTimer, 'id' | 'threadId' | 'mode'>,
): string {
	return timer.mode === 'new_session' ? `wakeup-${timer.id}` : timer.threadId;
}

export function formatWakeupTimerMessage(
	timer: Pick<AgentWakeupTimer, 'id' | 'wakeAt' | 'reason' | 'mode'>,
): string {
	if (timer.mode === 'new_session') {
		return [
			'<wakeup-timer>',
			`This new session was started by a scheduled wakeup (id: ${timer.id}, scheduled for ${timer.wakeAt.toISOString()}).`,
			`Objective: ${timer.reason}`,
			'Carry out the requested task or follow up with the user as needed.',
			'</wakeup-timer>',
		].join('\n');
	}
	return [
		'<wakeup-timer>',
		`Your scheduled wakeup timer (id: ${timer.id}, scheduled for ${timer.wakeAt.toISOString()}) has fired.`,
		`Reason: ${timer.reason}`,
		'Continue your task or follow up with the user as needed.',
		'</wakeup-timer>',
	].join('\n');
}

function wakeupTaskGroup(threadId: string): ScheduledTaskGroup {
	return { type: WAKEUP_TIMER_GROUP_TYPE, id: threadId };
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
	) {
		this.logger = this.logger.scoped('agents');
	}

	async scheduleWakeup(params: ScheduleWakeupParams): Promise<AgentWakeupTimer> {
		if (await this.threadRepository.isScheduleTest(params.threadId)) {
			throw new UserError('Wakeup timers are not available inside schedule test sessions.');
		}

		const now = Date.now();
		const wakeMs = params.wakeAt.getTime();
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

		const reason = params.reason.trim();
		if (!reason) {
			throw new UserError('Wakeup reason must not be empty.');
		}
		if (reason.length > WAKEUP_REASON_MAX_CHARS) {
			throw new UserError(`Wakeup reason must not exceed ${WAKEUP_REASON_MAX_CHARS} characters.`);
		}

		const pendingCount = await this.timerRepository.countPendingByThread(params.threadId);
		if (pendingCount >= MAX_PENDING_WAKEUPS_PER_THREAD) {
			throw new UserError(
				`This session already has ${MAX_PENDING_WAKEUPS_PER_THREAD} pending wakeup timers. Cancel one before scheduling another.`,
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
			mode: params.mode ?? 'same_session',
		});

		try {
			await this.scheduleExecution(timer);
		} catch (error) {
			await this.timerRepository.cancelById(timer.id, timer.threadId, new Date());
			throw error;
		}

		this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
		return timer;
	}

	async listPendingForThread(threadId: string): Promise<AgentWakeupTimer[]> {
		return await this.timerRepository.findPendingByThread(threadId);
	}

	async findPendingThreadIdsByProject(projectId: string): Promise<string[]> {
		return await this.timerRepository.findPendingThreadIdsByProject(projectId);
	}

	async cancelWakeup(timerId: string, threadId: string): Promise<boolean> {
		const existing = await this.timerRepository.findById(timerId);
		const cancelled = await this.timerRepository.cancelById(timerId, threadId, new Date());
		if (!cancelled) return false;

		this.scheduledTaskManager.deregisterTarget(wakeupTaskGroup(threadId), timerId);
		await this.deprovisionTimerSafely(threadId, timerId);

		if (existing) {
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
	 * Clears in-process scheduled tasks and durable scheduler jobs for a thread whose DB
	 * rows were already removed by cascade delete.
	 */
	async cleanupDeletedThread(threadId: string, _knownTimerIds?: string[]): Promise<void> {
		this.scheduledTaskManager.deregisterGroup(wakeupTaskGroup(threadId));
		await this.deprovisionThreadSafely(threadId);
	}

	/**
	 * Re-arms pending DB wakeup timers after a process restart when the durable
	 * scheduler is disabled.
	 */
	async rearmPendingLocalTimers(): Promise<void> {
		if (this.isDurableSchedulerEnabled()) return;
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

		this.scheduledTaskManager.deregisterTarget(wakeupTaskGroup(timer.threadId), timer.id);

		const now = new Date();
		if (timer.wakeAt.getTime() > now.getTime()) {
			if (!this.isDurableSchedulerEnabled()) {
				this.scheduleLocalTimer(timer);
			}
			return 'duplicate';
		}

		const thread = await this.threadRepository.findOneBy({ id: timer.threadId });
		if (!thread) {
			this.logger.debug('Dropping wakeup timer for deleted thread', {
				timerId: timer.id,
				threadId: timer.threadId,
			});
			await this.timerRepository.cancelById(timer.id, timer.threadId, now);
			return 'stale';
		}

		// Dispatch before marking the timer fired so transient failures remain
		// retryable. Queue-backed paths use a deterministic messageId, making retries
		// idempotent; one-off durable jobs retire themselves without deprovisioning.
		const outcome = await this.dispatchWakeTurn(timer);
		if (outcome === 'stale') {
			await this.timerRepository.cancelById(timer.id, timer.threadId, new Date());
			this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
			return 'stale';
		}

		const claimed = await this.timerRepository.claimForFire(timer.id, new Date());
		this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
		return claimed ? 'dispatched' : 'duplicate';
	}

	private isDurableSchedulerEnabled(): boolean {
		// oxlint-disable-next-line typescript/no-deprecated -- mirrors DurableScheduler activation
		return this.globalConfig.scheduler.enabled;
	}

	private async scheduleExecution(timer: AgentWakeupTimer): Promise<void> {
		if (this.isDurableSchedulerEnabled()) {
			const payload: AgentWakeupTimerJobPayload = {
				timerId: timer.id,
				threadId: timer.threadId,
				agentId: timer.agentId,
			};
			await this.provisioner.provision({
				owner: this.owner.member(timer.threadId, timer.id),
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
		const group = wakeupTaskGroup(timer.threadId);
		this.scheduledTaskManager.deregisterTarget(group, timer.id);
		this.scheduledTaskManager.registerOnce(group, timer.id, fireAt, () => {
			this.triggerLocalFire(timer);
		});
	}

	private triggerLocalFire(timer: AgentWakeupTimer): void {
		void this.handleScheduledFire(timer.id).catch((error: unknown) => {
			if (error instanceof OperationalError && error.message.includes('deferring wakeup timer')) {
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

	private async deprovisionTimerSafely(threadId: string, timerId: string): Promise<void> {
		if (!this.isDurableSchedulerEnabled()) return;
		try {
			await this.provisioner.deprovisionOwnerMember(this.owner.member(threadId, timerId));
		} catch (error) {
			this.logger.warn('Failed to deprovision wakeup timer job', {
				threadId,
				timerId,
				error: error instanceof Error ? error.message : String(error),
			});
		}
	}

	private async deprovisionThreadSafely(threadId: string): Promise<void> {
		if (!this.isDurableSchedulerEnabled()) return;
		try {
			await this.provisioner.deprovisionOwner(this.owner.ref(threadId));
		} catch (error) {
			this.logger.warn('Failed to deprovision thread wakeup timer jobs', {
				threadId,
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
	}

	private async dispatchWakeTurn(timer: AgentWakeupTimer): Promise<'dispatched' | 'stale'> {
		const isNewSession = timer.mode === 'new_session';
		const targetThreadId = wakeupTargetThreadId(timer);
		const sessionMode = isNewSession ? 'new' : 'existing';
		const message = formatWakeupTimerMessage(timer);
		const messageId = `wakeup-timer:${timer.id}`;

		const systemAgent = this.systemAgents.get(timer.agentId);
		if (systemAgent) {
			const userId = userIdFromSystemChatMemoryResourceId(timer.resourceId);
			const user = userId ? await this.userRepository.findByIdWithRole(userId) : null;
			if (!user || user.disabled) return 'stale';
			const thread = await this.threadRepository.findOwnedById(
				systemAgent.agentId,
				user.id,
				timer.threadId,
			);
			if (!thread || !(await canUseSystemAgent(systemAgent, user, thread.projectId))) {
				return 'stale';
			}

			if (isNewSession) {
				await this.systemAgentExecution.createThread({
					agentId: systemAgent.agentId,
					user,
					projectId: thread.projectId,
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
