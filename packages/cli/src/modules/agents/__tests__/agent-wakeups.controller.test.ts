import { ControllerRegistryMetadata } from '@n8n/decorators';
import type { AuthenticatedRequest, User } from '@n8n/db';
import { Container } from '@n8n/di';
import { NotFoundError, UserError } from '@n8n/errors';
import type { Response } from 'express';
import { mock } from 'vitest-mock-extended';

import { AgentWakeupsController } from '../agent-wakeups.controller';
import type { ProjectAgent } from '../entities/agent.entity';
import type { AgentWakeupTimer } from '../entities/agent-wakeup-timer.entity';
import type { AgentExecutionThreadRepository } from '../repositories/agent-execution-thread.repository';
import type { AgentRepository } from '../repositories/agent.repository';
import type { AgentWakeupTimerService } from '../scheduling/agent-wakeup-timer.service';

describe('AgentWakeupsController', () => {
	const now = new Date('2026-12-15T12:00:00.000Z');
	const futureIso = '2026-12-15T13:00:00.000Z';

	let wakeupTimerService: ReturnType<typeof mock<AgentWakeupTimerService>>;
	let agentRepository: ReturnType<typeof mock<AgentRepository>>;
	let threadRepository: ReturnType<typeof mock<AgentExecutionThreadRepository>>;
	let controller: AgentWakeupsController;

	const makeReq = (projectId = 'project-1', userId = 'user-1') =>
		({
			params: { projectId },
			user: { id: userId } as User,
		}) as unknown as AuthenticatedRequest<{ projectId: string }>;

	const makeTimer = (overrides: Partial<AgentWakeupTimer> = {}): AgentWakeupTimer =>
		({
			id: 'timer-1',
			agentId: 'agent-1',
			projectId: 'project-1',
			threadId: null,
			resourceId: 'n8n-chat-production:user-1',
			principalHash: 'hash',
			executionId: null,
			wakeAt: new Date(futureIso),
			reason: 'Send reminder',
			mode: 'new_session',
			status: 'pending',
			metadata: { source_app: 'calendar' },
			firedAt: null,
			cancelledAt: null,
			createdAt: now,
			updatedAt: now,
			...overrides,
		}) as AgentWakeupTimer;

	beforeEach(() => {
		wakeupTimerService = mock<AgentWakeupTimerService>();
		agentRepository = mock<AgentRepository>();
		threadRepository = mock<AgentExecutionThreadRepository>();
		controller = new AgentWakeupsController(wakeupTimerService, agentRepository, threadRepository);
	});

	describe('route access scopes', () => {
		const metadata = Container.get(ControllerRegistryMetadata).getControllerMetadata(
			AgentWakeupsController as never,
		);
		const routeCases = Array.from(metadata.routes.entries()).map(([handlerName, route]) => ({
			handlerName,
			route,
		}));

		it.each(routeCases)('$handlerName is gated by a project-scoped agent:* check', ({ route }) => {
			expect(route.accessScope).toBeDefined();
			expect(route.accessScope?.globalOnly).toBe(false);
			expect(route.accessScope?.scope.startsWith('agent:')).toBe(true);
		});
	});

	it('lists project-wide wakeups with calendar filters', async () => {
		wakeupTimerService.listWakeups.mockResolvedValue([makeTimer()]);

		const result = await controller.listProjectWakeups(makeReq(), mock<Response>(), {
			from: '2026-12-15T00:00:00.000Z',
			to: '2026-12-16T00:00:00.000Z',
			includeHidden: false,
		});

		expect(wakeupTimerService.listWakeups).toHaveBeenCalledWith(
			expect.objectContaining({
				projectId: 'project-1',
				status: 'pending',
				includeHidden: false,
			}),
		);
		expect(result).toHaveLength(1);
		expect(result[0]?.metadata).toEqual({ source_app: 'calendar' });
	});

	it('creates a standalone new_session wakeup via REST API without threadId', async () => {
		agentRepository.findByIdAndProjectId.mockResolvedValue({
			id: 'agent-1',
			projectId: 'project-1',
			activeVersionId: 'ver-1',
		} as ProjectAgent);
		wakeupTimerService.scheduleWakeup.mockResolvedValue(makeTimer());

		const result = await controller.createWakeup(makeReq(), mock<Response>(), 'agent-1', {
			wakeAt: futureIso,
			reason: 'Send reminder',
			metadata: { source_app: 'calendar' },
		});

		expect(wakeupTimerService.scheduleWakeup).toHaveBeenCalledWith(
			expect.objectContaining({
				threadId: null,
				mode: 'new_session',
				resourceId: 'n8n-chat-production:user-1',
				metadata: { source_app: 'calendar' },
			}),
		);
		expect(result.id).toBe('timer-1');
	});

	it('rejects same_session creation without threadId', async () => {
		agentRepository.findByIdAndProjectId.mockResolvedValue({
			id: 'agent-1',
			projectId: 'project-1',
			activeVersionId: null,
		} as ProjectAgent);

		await expect(
			controller.createWakeup(makeReq(), mock<Response>(), 'agent-1', {
				wakeAt: futureIso,
				reason: 'Resume thread',
				mode: 'same_session',
			}),
		).rejects.toThrow(UserError);
	});

	it('throws NotFoundError when cancelling a missing timer', async () => {
		agentRepository.findByIdAndProjectId.mockResolvedValue({
			id: 'agent-1',
			projectId: 'project-1',
		} as ProjectAgent);
		wakeupTimerService.cancelWakeupForAgent.mockResolvedValue(false);

		await expect(
			controller.cancelWakeup(makeReq(), mock<Response>(), 'agent-1', 'missing-id'),
		).rejects.toThrow(NotFoundError);
	});
});
