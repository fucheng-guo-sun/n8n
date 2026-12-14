import { ScheduledJobMisfirePolicy, ScheduledJobOwnerType } from '@n8n/constants';
import type { GlobalConfig } from '@n8n/config';
import type { Logger } from '@n8n/backend-common';
import type { User, UserRepository } from '@n8n/db';
import { UserError } from '@n8n/errors';
import { mock } from 'vitest-mock-extended';

import * as checkAccess from '@/permissions.ee/check-access';
import type { AgentSessionScheduledJobOwner } from '@/scheduling/agent-session-scheduled-job-owner';
import type { DurableJobProvisioner } from '@/scheduling/durable-job-provisioner';

import type { AgentExecutionUpdateBroadcaster } from '../../agent-execution-update-broadcaster';
import type { AgentMessageQueueService } from '../../agent-message-queue.service';
import type { AgentExecutionThread } from '../../entities/agent-execution-thread.entity';
import type { AgentWakeupTimer } from '../../entities/agent-wakeup-timer.entity';
import type { ChatIntegrationRegistry } from '../../integrations/agent-chat-integration';
import type { AgentExecutionThreadRepository } from '../../repositories/agent-execution-thread.repository';
import type { AgentWakeupTimerRepository } from '../../repositories/agent-wakeup-timer.repository';
import type { AgentRepository } from '../../repositories/agent.repository';
import type { SystemAgentExecutionService } from '../../system-agents/system-agent-execution.service';
import type { SystemAgentRegistry } from '../../system-agents/system-agent-registry';
import { AGENT_WAKEUP_TIMER_TASK_TYPE } from '../agent-wakeup-timer-job';
import {
	AgentWakeupTimerService,
	MAX_PENDING_WAKEUPS_PER_THREAD,
	WAKEUP_MAX_DELAY_MS,
} from '../agent-wakeup-timer.service';

describe('AgentWakeupTimerService', () => {
	const now = new Date('2026-12-14T12:00:00.000Z');

	let logger: ReturnType<typeof mock<Logger>>;
	let globalConfig: GlobalConfig;
	let timerRepository: ReturnType<typeof mock<AgentWakeupTimerRepository>>;
	let provisioner: ReturnType<typeof mock<DurableJobProvisioner>>;
	let owner: AgentSessionScheduledJobOwner;
	let updates: ReturnType<typeof mock<AgentExecutionUpdateBroadcaster>>;
	let messageQueue: ReturnType<typeof mock<AgentMessageQueueService>>;
	let agentRepository: ReturnType<typeof mock<AgentRepository>>;
	let threadRepository: ReturnType<typeof mock<AgentExecutionThreadRepository>>;
	let userRepository: ReturnType<typeof mock<UserRepository>>;
	let integrationRegistry: ReturnType<typeof mock<ChatIntegrationRegistry>>;
	let systemAgents: ReturnType<typeof mock<SystemAgentRegistry>>;
	let systemAgentExecution: ReturnType<typeof mock<SystemAgentExecutionService>>;
	let service: AgentWakeupTimerService;

	const makeTimer = (overrides: Partial<AgentWakeupTimer> = {}): AgentWakeupTimer =>
		({
			id: 'timer-1',
			threadId: 'thread-1',
			agentId: 'agent-1',
			projectId: 'project-1',
			resourceId: 'draft-chat:user-1',
			principalHash: null,
			executionId: 'exec-1',
			wakeAt: new Date(now.getTime() + 30 * 60_000),
			reason: 'Check build status',
			status: 'pending',
			firedAt: null,
			cancelledAt: null,
			createdAt: now,
			updatedAt: now,
			...overrides,
		}) as AgentWakeupTimer;

	beforeEach(() => {
		vi.useFakeTimers();
		vi.setSystemTime(now);

		logger = mock<Logger>();
		logger.scoped.mockReturnValue(logger);
		globalConfig = { scheduler: { enabled: true } } as unknown as GlobalConfig;
		timerRepository = mock<AgentWakeupTimerRepository>();
		provisioner = mock<DurableJobProvisioner>();
		owner = {
			ownerType: ScheduledJobOwnerType.AgentSession,
			member: (threadId: string, timerId: string) => ({
				ownerType: ScheduledJobOwnerType.AgentSession,
				ownerId: threadId,
				ownerMemberId: timerId,
			}),
			ref: (threadId: string) => ({
				ownerType: ScheduledJobOwnerType.AgentSession,
				ownerId: threadId,
			}),
		} as unknown as AgentSessionScheduledJobOwner;
		updates = mock<AgentExecutionUpdateBroadcaster>();
		messageQueue = mock<AgentMessageQueueService>();
		agentRepository = mock<AgentRepository>();
		threadRepository = mock<AgentExecutionThreadRepository>();
		userRepository = mock<UserRepository>();
		integrationRegistry = mock<ChatIntegrationRegistry>();
		systemAgents = mock<SystemAgentRegistry>();
		systemAgents.get.mockReturnValue(undefined);
		systemAgentExecution = mock<SystemAgentExecutionService>();

		service = new AgentWakeupTimerService(
			logger,
			globalConfig,
			timerRepository,
			provisioner,
			owner,
			updates,
			messageQueue,
			agentRepository,
			threadRepository,
			userRepository,
			integrationRegistry,
			systemAgents,
			systemAgentExecution,
		);
	});

	afterEach(() => {
		service.onShutdown();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	describe('scheduleWakeup', () => {
		it('rejects wake times less than 10 seconds in the future', async () => {
			await expect(
				service.scheduleWakeup({
					threadId: 'thread-1',
					agentId: 'agent-1',
					projectId: 'project-1',
					resourceId: 'draft-chat:user-1',
					principalHash: null,
					executionId: 'exec-1',
					wakeAt: new Date(now.getTime() + 5_000),
					reason: 'Too soon',
				}),
			).rejects.toThrow(UserError);
		});

		it('rejects wake times more than 30 days in the future', async () => {
			await expect(
				service.scheduleWakeup({
					threadId: 'thread-1',
					agentId: 'agent-1',
					projectId: 'project-1',
					resourceId: 'draft-chat:user-1',
					principalHash: null,
					executionId: 'exec-1',
					wakeAt: new Date(now.getTime() + WAKEUP_MAX_DELAY_MS + 60_000),
					reason: 'Too far',
				}),
			).rejects.toThrow(UserError);
		});

		it('rejects when the thread already has the maximum pending timers', async () => {
			timerRepository.countPendingByThread.mockResolvedValue(MAX_PENDING_WAKEUPS_PER_THREAD);

			await expect(
				service.scheduleWakeup({
					threadId: 'thread-1',
					agentId: 'agent-1',
					projectId: 'project-1',
					resourceId: 'draft-chat:user-1',
					principalHash: null,
					executionId: 'exec-1',
					wakeAt: new Date(now.getTime() + 60_000),
					reason: 'Overflow',
				}),
			).rejects.toThrow(UserError);
		});

		it('persists the timer, provisions a one_off durable job with Coalesce, and notifies clients', async () => {
			const wakeAt = new Date(now.getTime() + 30 * 60_000);
			const created = makeTimer({ wakeAt });
			timerRepository.countPendingByThread.mockResolvedValue(0);
			timerRepository.create.mockResolvedValue(created);

			const result = await service.scheduleWakeup({
				threadId: 'thread-1',
				agentId: 'agent-1',
				projectId: 'project-1',
				resourceId: 'draft-chat:user-1',
				principalHash: null,
				executionId: 'exec-1',
				wakeAt,
				reason: '  Check build status  ',
			});

			expect(result).toBe(created);
			expect(provisioner.provision).toHaveBeenCalledWith({
				owner: {
					ownerType: ScheduledJobOwnerType.AgentSession,
					ownerId: 'thread-1',
					ownerMemberId: 'timer-1',
				},
				taskType: AGENT_WAKEUP_TIMER_TASK_TYPE,
				payload: {
					timerId: 'timer-1',
					threadId: 'thread-1',
					agentId: 'agent-1',
				},
				desired: [
					{
						name: 'agent-wakeup:timer-1',
						schedule: { kind: 'one_off', fireAt: wakeAt },
						firstRunAt: wakeAt,
					},
				],
				misfirePolicy: ScheduledJobMisfirePolicy.Coalesce,
			});
			expect(updates.notify).toHaveBeenCalledWith({
				projectId: 'project-1',
				agentId: 'agent-1',
				threadId: 'thread-1',
				executionId: 'exec-1',
			});
		});

		it('cancels the persisted timer row if durable job provisioning fails', async () => {
			const wakeAt = new Date(now.getTime() + 60_000);
			const created = makeTimer({ wakeAt });
			timerRepository.countPendingByThread.mockResolvedValue(0);
			timerRepository.create.mockResolvedValue(created);
			provisioner.provision.mockRejectedValue(new Error('DB write failed'));

			await expect(
				service.scheduleWakeup({
					threadId: 'thread-1',
					agentId: 'agent-1',
					projectId: 'project-1',
					resourceId: 'draft-chat:user-1',
					principalHash: null,
					executionId: 'exec-1',
					wakeAt,
					reason: 'Check build status',
				}),
			).rejects.toThrow('DB write failed');

			expect(timerRepository.cancelById).toHaveBeenCalledWith('timer-1', 'thread-1', now);
		});
	});

	describe('handleScheduledFire', () => {
		it('returns stale when the timer is already cancelled', async () => {
			timerRepository.findById.mockResolvedValue(makeTimer({ status: 'cancelled' }));

			const outcome = await service.handleScheduledFire('timer-1');

			expect(outcome).toBe('stale');
			expect(messageQueue.enqueue).not.toHaveBeenCalled();
		});

		it('returns duplicate without enqueuing a turn when claimForFire loses a race', async () => {
			timerRepository.findById.mockResolvedValue(makeTimer());
			timerRepository.claimForFire.mockResolvedValue(false);

			const outcome = await service.handleScheduledFire('timer-1');

			expect(outcome).toBe('duplicate');
			expect(messageQueue.enqueue).not.toHaveBeenCalled();
		});

		it('enqueues a hidden message for a draft chat session and deprovisions the job', async () => {
			const timer = makeTimer({ resourceId: 'draft-chat:user-1' });
			timerRepository.findById.mockResolvedValue(timer);
			timerRepository.claimForFire.mockResolvedValue(true);
			threadRepository.findOneBy.mockResolvedValue({ id: 'thread-1' } as AgentExecutionThread);
			userRepository.findByIdWithRole.mockResolvedValue({ id: 'user-1', disabled: false } as User);
			vi.spyOn(checkAccess, 'userHasScopes').mockResolvedValue(true);

			const outcome = await service.handleScheduledFire('timer-1');

			expect(outcome).toBe('dispatched');
			expect(provisioner.deprovisionOwnerMember).toHaveBeenCalledWith({
				ownerType: ScheduledJobOwnerType.AgentSession,
				ownerId: 'thread-1',
				ownerMemberId: 'timer-1',
			});
			expect(messageQueue.enqueue).toHaveBeenCalledWith({
				agentId: 'agent-1',
				projectId: 'project-1',
				threadId: 'thread-1',
				sessionMode: 'existing',
				source: 'chat',
				payload: {
					kind: 'preview',
					userId: 'user-1',
					resourceId: 'draft-chat:user-1',
					message: expect.stringContaining('Check build status'),
					hidden: true,
					messageId: 'wakeup-timer:timer-1',
				},
			});
		});

		it('enqueues a hidden published message for an n8n-chat production session', async () => {
			const timer = makeTimer({ resourceId: 'n8n-chat-production:user-2' });
			timerRepository.findById.mockResolvedValue(timer);
			timerRepository.claimForFire.mockResolvedValue(true);
			threadRepository.findOneBy.mockResolvedValue({ id: 'thread-1' } as AgentExecutionThread);
			userRepository.findByIdWithRole.mockResolvedValue({ id: 'user-2', disabled: false } as User);
			vi.spyOn(checkAccess, 'userHasScopes').mockResolvedValue(true);

			const outcome = await service.handleScheduledFire('timer-1');

			expect(outcome).toBe('dispatched');
			expect(messageQueue.enqueue).toHaveBeenCalledWith(
				expect.objectContaining({
					sessionMode: 'existing',
					source: 'n8n_chat_production',
					payload: expect.objectContaining({
						kind: 'n8n_chat',
						userId: 'user-2',
						hidden: true,
						messageId: 'wakeup-timer:timer-1',
					}),
				}),
			);
		});
	});

	describe('cancelAllForThread', () => {
		it('cancels all pending timers, deprovisions the thread owner, and broadcasts an update', async () => {
			timerRepository.cancelAllPendingForThread.mockResolvedValue(['timer-1', 'timer-2']);

			const count = await service.cancelAllForThread('thread-1', {
				projectId: 'project-1',
				agentId: 'agent-1',
			});

			expect(count).toBe(2);
			expect(provisioner.deprovisionOwner).toHaveBeenCalledWith({
				ownerType: ScheduledJobOwnerType.AgentSession,
				ownerId: 'thread-1',
			});
			expect(updates.notify).toHaveBeenCalledWith({
				projectId: 'project-1',
				agentId: 'agent-1',
				threadId: 'thread-1',
				executionId: '',
			});
		});
	});
});
