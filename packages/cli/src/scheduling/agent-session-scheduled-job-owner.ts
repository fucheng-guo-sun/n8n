import { ModuleRegistry } from '@n8n/backend-common';
import { ScheduledJobOwnerType } from '@n8n/constants';
import type { ScheduledJobOwner, ScheduledJobOwnerRef } from '@n8n/db';
import { Container, Service } from '@n8n/di';
import { UnexpectedError } from '@n8n/errors';
import type { ScheduledJobOwnerResolver } from '@n8n/scheduler';

/**
 * Marks an agent session thread as the owner of the durable wakeup timer jobs
 * it creates. A session exists as long as its `agent_execution_threads` row
 * exists, regardless of whether the agent is draft or published.
 *
 * The agents module is optional, so this resolver loads the repository on
 * demand. When the module is not active, it throws so reconciliation leaves
 * agent-session jobs untouched.
 */
@Service()
export class AgentSessionScheduledJobOwner implements ScheduledJobOwnerResolver {
	readonly ownerType = ScheduledJobOwnerType.AgentSession;

	constructor(private readonly moduleRegistry: ModuleRegistry) {}

	/** The owner of one wakeup timer job in a session thread. */
	member(threadId: string, timerId: string): ScheduledJobOwner {
		return { ownerType: this.ownerType, ownerId: threadId, ownerMemberId: timerId };
	}

	/** The owner of all wakeup timer jobs in a session thread. */
	ref(threadId: string): ScheduledJobOwnerRef {
		return { ownerType: this.ownerType, ownerId: threadId };
	}

	async findExisting(ownerIds: string[]): Promise<Set<string>> {
		if (!this.moduleRegistry.isActive('agents')) {
			throw new UnexpectedError(
				'Cannot resolve agent session liveness: the agents module is not active',
			);
		}

		const { AgentExecutionThreadRepository } = await import(
			'@/modules/agents/repositories/agent-execution-thread.repository.js'
		);
		return await Container.get(AgentExecutionThreadRepository).findExistingIds(ownerIds);
	}
}
