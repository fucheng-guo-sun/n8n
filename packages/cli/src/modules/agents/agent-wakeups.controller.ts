import {
	CreateAgentWakeupTimerDto,
	ListAgentWakeupTimersQueryDto,
	UpdateAgentWakeupTimerDto,
	type AgentWakeupTimerDto,
} from '@n8n/api-types';
import type { AuthenticatedRequest } from '@n8n/db';
import {
	Body,
	Delete,
	Get,
	Param,
	Patch,
	Post,
	ProjectScope,
	Query,
	RestController,
} from '@n8n/decorators';
import { NotFoundError, UserError } from '@n8n/errors';
import type { Response } from 'express';

import { hashAgentSandboxPrincipal } from './agent-sandbox-principal';
import { AgentExecutionThreadRepository } from './repositories/agent-execution-thread.repository';
import { AgentRepository } from './repositories/agent.repository';
import {
	AgentWakeupTimerService,
	toAgentWakeupTimerDto,
} from './scheduling/agent-wakeup-timer.service';
import {
	draftChatMemoryResourceId,
	productionChatMemoryResourceId,
} from './utils/agent-memory-scope';
import { getAgentOrThrow } from './utils/get-agent-or-throw';

const DEFAULT_WAKEUPS_LIST_LIMIT = 100;

@RestController('/projects/:projectId/agents/v2')
export class AgentWakeupsController {
	constructor(
		private readonly wakeupTimerService: AgentWakeupTimerService,
		private readonly agentRepository: AgentRepository,
		private readonly threadRepository: AgentExecutionThreadRepository,
	) {}

	@Get('/wakeups')
	@ProjectScope('agent:read')
	async listProjectWakeups(
		req: AuthenticatedRequest<{ projectId: string }>,
		_res: Response,
		@Query query: ListAgentWakeupTimersQueryDto,
	): Promise<AgentWakeupTimerDto[]> {
		const timers = await this.wakeupTimerService.listWakeups({
			projectId: req.params.projectId,
			agentId: query.agentId,
			threadId: query.threadId,
			status: query.status ?? 'pending',
			from: query.from ? new Date(query.from) : undefined,
			to: query.to ? new Date(query.to) : undefined,
			includeHidden: query.includeHidden ?? false,
			limit: query.limit ?? DEFAULT_WAKEUPS_LIST_LIMIT,
		});
		return timers.map(toAgentWakeupTimerDto);
	}

	@Get('/:agentId/wakeups')
	@ProjectScope('agent:read')
	async listAgentWakeups(
		req: AuthenticatedRequest<{ projectId: string }>,
		_res: Response,
		@Param('agentId') agentId: string,
		@Query query: ListAgentWakeupTimersQueryDto,
	): Promise<AgentWakeupTimerDto[]> {
		const projectId = req.params.projectId;
		await getAgentOrThrow(this.agentRepository, agentId, projectId);
		const timers = await this.wakeupTimerService.listWakeups({
			projectId,
			agentId,
			threadId: query.threadId,
			status: query.status ?? 'pending',
			from: query.from ? new Date(query.from) : undefined,
			to: query.to ? new Date(query.to) : undefined,
			includeHidden: query.includeHidden ?? false,
			limit: query.limit ?? DEFAULT_WAKEUPS_LIST_LIMIT,
		});
		return timers.map(toAgentWakeupTimerDto);
	}

	@Post('/:agentId/wakeups')
	@ProjectScope('agent:execute')
	async createWakeup(
		req: AuthenticatedRequest<{ projectId: string }>,
		_res: Response,
		@Param('agentId') agentId: string,
		@Body payload: CreateAgentWakeupTimerDto,
	): Promise<AgentWakeupTimerDto> {
		const projectId = req.params.projectId;
		const agent = await getAgentOrThrow(this.agentRepository, agentId, projectId);

		const threadId = payload.threadId ?? null;
		const mode = payload.mode ?? (threadId ? 'same_session' : 'new_session');
		if (mode === 'same_session' && !threadId) {
			throw new UserError('A threadId is required for same_session wakeups.');
		}

		let resourceId = agent.activeVersionId
			? productionChatMemoryResourceId(req.user.id)
			: draftChatMemoryResourceId(req.user.id);

		if (threadId) {
			const thread = await this.threadRepository.findOneBy({ id: threadId, projectId, agentId });
			if (!thread) {
				throw new NotFoundError(`Thread "${threadId}" not found`);
			}
			if (thread.accessScope === 'user' && thread.ownerId !== req.user.id) {
				throw new NotFoundError(`Thread "${threadId}" not found`);
			}
			// Preserve draft resource scope for preview threads.
			if (thread.accessScope === 'user' && !agent.activeVersionId) {
				resourceId = draftChatMemoryResourceId(req.user.id);
			}
		}

		const principalHash = hashAgentSandboxPrincipal({ type: 'n8n-user', userId: req.user.id });
		const timer = await this.wakeupTimerService.scheduleWakeup({
			threadId,
			agentId,
			projectId,
			resourceId,
			principalHash,
			executionId: null,
			wakeAt: new Date(payload.wakeAt),
			reason: payload.reason,
			mode,
			metadata: payload.metadata ?? null,
		});
		return toAgentWakeupTimerDto(timer);
	}

	@Patch('/:agentId/wakeups/:timerId')
	@ProjectScope('agent:execute')
	async updateWakeup(
		req: AuthenticatedRequest<{ projectId: string }>,
		_res: Response,
		@Param('agentId') agentId: string,
		@Param('timerId') timerId: string,
		@Body payload: UpdateAgentWakeupTimerDto,
	): Promise<AgentWakeupTimerDto> {
		const projectId = req.params.projectId;
		await getAgentOrThrow(this.agentRepository, agentId, projectId);
		const updated = await this.wakeupTimerService.updateWakeup(projectId, agentId, timerId, {
			wakeAt: payload.wakeAt !== undefined ? new Date(payload.wakeAt) : undefined,
			reason: payload.reason,
			metadata: payload.metadata,
		});
		if (!updated) {
			throw new NotFoundError(`Pending wakeup timer "${timerId}" not found`);
		}
		return toAgentWakeupTimerDto(updated);
	}

	@Delete('/:agentId/wakeups/:timerId')
	@ProjectScope('agent:execute')
	async cancelWakeup(
		req: AuthenticatedRequest<{ projectId: string }>,
		_res: Response,
		@Param('agentId') agentId: string,
		@Param('timerId') timerId: string,
	): Promise<{ success: true }> {
		const projectId = req.params.projectId;
		await getAgentOrThrow(this.agentRepository, agentId, projectId);
		const cancelled = await this.wakeupTimerService.cancelWakeupForAgent(
			projectId,
			agentId,
			timerId,
		);
		if (!cancelled) {
			throw new NotFoundError(`Pending wakeup timer "${timerId}" not found`);
		}
		return { success: true };
	}
}
