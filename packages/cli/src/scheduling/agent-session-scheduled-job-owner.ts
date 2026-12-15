import { ModuleRegistry } from '@n8n/backend-common';
import { ScheduledJobOwnerType } from '@n8n/constants';
import type { ScheduledJobOwner, ScheduledJobOwnerRef } from '@n8n/db';
import { Container, Service } from '@n8n/di';
import { UnexpectedError } from '@n8n/errors';
import type { ScheduledJobOwnerResolver } from '@n8n/scheduler';

const STANDALONE_AGENT_OWNER_PREFIX = 'agent:';

export function standaloneWakeupOwnerId(agentId: string): string {
	return `${STANDALONE_AGENT_OWNER_PREFIX}${agentId}`;
}

/**
 * Marks an agent session thread (or an agent directly, for standalone API-created
 * `new_session` wakeups) as the owner of durable wakeup timer jobs.
 *
 * The agents module is optional, so this resolver loads the repositories on
 * demand. When the module is not active, it throws so reconciliation leaves
 * agent-session jobs untouched.
 */
@Service()
export class AgentSessionScheduledJobOwner implements ScheduledJobOwnerResolver {
	readonly ownerType = ScheduledJobOwnerType.AgentSession;

	constructor(private readonly moduleRegistry: ModuleRegistry) {}

	/** The owner of one wakeup timer job in a session thread or standalone agent scope. */
	member(ownerId: string, timerId: string): ScheduledJobOwner {
		return { ownerType: this.ownerType, ownerId, ownerMemberId: timerId };
	}

	/** The owner of all wakeup timer jobs for one session thread or standalone agent scope. */
	ref(ownerId: string): ScheduledJobOwnerRef {
		return { ownerType: this.ownerType, ownerId };
	}

	async findExisting(ownerIds: string[]): Promise<Set<string>> {
		if (!this.moduleRegistry.isActive('agents')) {
			throw new UnexpectedError(
				'Cannot resolve agent session liveness: the agents module is not active',
			);
		}

		const threadIds: string[] = [];
		const agentIds: string[] = [];
		for (const ownerId of ownerIds) {
			if (ownerId.startsWith(STANDALONE_AGENT_OWNER_PREFIX)) {
				const agentId = ownerId.slice(STANDALONE_AGENT_OWNER_PREFIX.length);
				if (agentId) agentIds.push(agentId);
			} else {
				threadIds.push(ownerId);
			}
		}

		const existing = new Set<string>();
		if (threadIds.length > 0) {
			const { AgentExecutionThreadRepository } = await import(
				'@/modules/agents/repositories/agent-execution-thread.repository.js'
			);
			const foundThreads = await Container.get(AgentExecutionThreadRepository).findExistingIds(
				threadIds,
			);
			for (const id of foundThreads) existing.add(id);
		}

		if (agentIds.length > 0) {
			const { AgentRepository } = await import('@/modules/agents/repositories/agent.repository.js');
			const foundAgents = await Container.get(AgentRepository).findExistingIds(agentIds);
			for (const id of foundAgents) {
				existing.add(standaloneWakeupOwnerId(id));
			}
		}

		return existing;
	}
}
