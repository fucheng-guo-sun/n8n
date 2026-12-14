import { Logger } from '@n8n/backend-common';
import { GlobalConfig } from '@n8n/config';
import { ScheduledJobMisfirePolicy } from '@n8n/constants';
import { UserRepository } from '@n8n/db';
import { OnShutdown } from '@n8n/decorators';
import { Container, Service } from '@n8n/di';
import { OperationalError, UnexpectedError, UserError } from '@n8n/errors';
import { randomUUID } from 'node:crypto';

import { userHasScopes } from '@/permissions.ee/check-access';
import { AgentSessionScheduledJobOwner } from '@/scheduling/agent-session-scheduled-job-owner';
import { DurableJobProvisioner } from '@/scheduling/durable-job-provisioner';

import { AgentExecutionUpdateBroadcaster } from '../agent-execution-update-broadcaster';
import { AgentMessageQueueService } from '../agent-message-queue.service';
import { hashAgentSandboxPrincipal, isAgentSandboxPrincipalHash } from '../agent-sandbox-principal';
import type { AgentWakeupTimer } from '../entities/agent-wakeup-timer.entity';
import { ChatIntegrationRegistry } from '../integrations/agent-chat-integration';
import { AgentExecutionThreadRepository } from '../repositories/agent-execution-thread.repository';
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

/** Max delay accepted by Node's setTimeout (2^31 - 1 ms, ~24.8 days). */
const MAX_NODE_TIMEOUT_MS = 2_147_483_647;

export interface ScheduleWakeupParams {
	threadId: string;
	agentId: string;
	projectId: string;
	resourceId: string;
	principalHash: string | null;
	executionId: string | null;
	wakeAt: Date;
	reason: string;
}

export type WakeupFireOutcome = 'dispatched' | 'stale' | 'duplicate';

export function formatWakeupTimerMessage(
	timer: Pick<AgentWakeupTimer, 'id' | 'wakeAt' | 'reason'>,
): string {
	return [
		'<wakeup-timer>',
		`Your scheduled wakeup timer (id: ${timer.id}, scheduled for ${timer.wakeAt.toISOString()}) has fired.`,
		`Reason: ${timer.reason}`,
		'Continue your task or follow up with the user as needed.',
		'</wakeup-timer>',
	].join('\n');
}

@Service()
export class AgentWakeupTimerService {
	/** Fallback in-process timers used only when `N8N_SCHEDULER_ENABLED=false`. */
	private readonly localTimers = new Map<string, NodeJS.Timeout>();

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
	) {
		this.logger = this.logger.scoped('agents');
	}

	async scheduleWakeup(params: ScheduleWakeupParams): Promise<AgentWakeupTimer> {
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
		});

		try {
			await this.scheduleExecution(timer, delayMs);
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

	async cancelWakeup(timerId: string, threadId: string): Promise<boolean> {
		const existing = await this.timerRepository.findById(timerId);
		const cancelled = await this.timerRepository.cancelById(timerId, threadId, new Date());
		if (!cancelled) return false;

		this.clearLocalTimer(timerId);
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
		for (const id of cancelledIds) {
			this.clearLocalTimer(id);
		}
		await this.deprovisionThreadSafely(threadId);

		if (cancelledIds.length > 0 && scope) {
			this.notifyThreadUpdated(scope.projectId, scope.agentId, threadId, null);
		}
		return cancelledIds.length;
	}

	async handleScheduledFire(timerId: string): Promise<WakeupFireOutcome> {
		this.clearLocalTimer(timerId);

		const timer = await this.timerRepository.findById(timerId);
		if (!timer || timer.status !== 'pending') {
			if (timer) await this.deprovisionTimerSafely(timer.threadId, timer.id);
			return 'stale';
		}

		const claimed = await this.timerRepository.claimForFire(timer.id, new Date());
		if (!claimed) {
			return 'duplicate';
		}

		await this.deprovisionTimerSafely(timer.threadId, timer.id);

		const thread = await this.threadRepository.findOneBy({ id: timer.threadId });
		if (!thread) {
			this.logger.debug('Dropping wakeup timer for deleted thread', {
				timerId: timer.id,
				threadId: timer.threadId,
			});
			return 'stale';
		}

		await this.dispatchWakeTurn(timer);
		this.notifyThreadUpdated(timer.projectId, timer.agentId, timer.threadId, timer.executionId);
		return 'dispatched';
	}

	@OnShutdown()
	onShutdown(): void {
		for (const handle of this.localTimers.values()) {
			clearTimeout(handle);
		}
		this.localTimers.clear();
	}

	private isDurableSchedulerEnabled(): boolean {
		// oxlint-disable-next-line typescript/no-deprecated -- mirrors DurableScheduler activation
		return this.globalConfig.scheduler.enabled;
	}

	private async scheduleExecution(timer: AgentWakeupTimer, delayMs: number): Promise<void> {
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

		const boundedDelay = Math.min(delayMs, MAX_NODE_TIMEOUT_MS);
		const handle = setTimeout(() => {
			this.localTimers.delete(timer.id);
			void this.handleScheduledFire(timer.id).catch((error: unknown) => {
				this.logger.warn('Fallback wakeup timer fire failed', {
					timerId: timer.id,
					threadId: timer.threadId,
					error: error instanceof Error ? error.message : String(error),
				});
			});
		}, boundedDelay);
		handle.unref();
		this.localTimers.set(timer.id, handle);
	}

	private clearLocalTimer(timerId: string): void {
		const handle = this.localTimers.get(timerId);
		if (handle) {
			clearTimeout(handle);
			this.localTimers.delete(timerId);
		}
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

	private async dispatchWakeTurn(timer: AgentWakeupTimer): Promise<void> {
		const message = formatWakeupTimerMessage(timer);
		const messageId = `wakeup-timer:${timer.id}`;

		const systemAgent = this.systemAgents.get(timer.agentId);
		if (systemAgent) {
			const userId = userIdFromSystemChatMemoryResourceId(timer.resourceId);
			const user = userId ? await this.userRepository.findByIdWithRole(userId) : null;
			if (!user || user.disabled) return;
			const thread = await this.threadRepository.findOwnedById(
				systemAgent.agentId,
				user.id,
				timer.threadId,
			);
			if (!thread || !(await canUseSystemAgent(systemAgent, user, thread.projectId))) return;

			await this.systemAgentExecution.sendMessage({
				agentId: systemAgent.agentId,
				user,
				threadId: timer.threadId,
				message,
				hidden: true,
				messageId,
			});
			return;
		}

		const draftUserId = userIdFromDraftChatMemoryResourceId(timer.resourceId);
		const prodUserId = draftUserId
			? undefined
			: userIdFromProductionChatMemoryResourceId(timer.resourceId);
		const chatUserId = draftUserId ?? prodUserId;

		if (chatUserId) {
			await this.assertUserCanExecute(chatUserId, timer.projectId, timer.principalHash);
			await this.messageQueue.enqueue({
				agentId: timer.agentId,
				projectId: timer.projectId,
				threadId: timer.threadId,
				sessionMode: 'existing',
				source: draftUserId ? 'chat' : N8N_CHAT_PRODUCTION_SOURCE,
				payload: {
					kind: draftUserId ? 'preview' : 'n8n_chat',
					userId: chatUserId,
					resourceId: timer.resourceId,
					message,
					hidden: true,
					messageId,
				},
			});
			return;
		}

		const integrationType = integrationTypeFromMemoryResourceId(timer.resourceId);
		if (
			integrationType &&
			this.integrationRegistry.get(integrationType) &&
			timer.principalHash &&
			isAgentSandboxPrincipalHash(timer.principalHash)
		) {
			const agent = await this.agentRepository.findById(timer.agentId);
			if (!agent) return;
			const { AgentExecutionOrchestratorService } = await import(
				'../agent-execution-orchestrator.service.js'
			);
			const orchestrator = Container.get(AgentExecutionOrchestratorService);
			await orchestrator.executeForWake({
				agentId: agent.id,
				projectId: agent.projectId,
				message,
				memory: { threadId: timer.threadId, resourceId: timer.resourceId },
				abortSignal: new AbortController().signal,
				identity: {
					type: 'published',
					integrationType,
					principalHash: timer.principalHash,
				},
			});
			return;
		}

		this.logger.warn('Unsupported wakeup timer resourceId; skipping wake dispatch', {
			timerId: timer.id,
			threadId: timer.threadId,
			resourceId: timer.resourceId,
		});
	}

	private async assertUserCanExecute(
		userId: string,
		projectId: string,
		principalHash: string | null,
	): Promise<void> {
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
	}
}
