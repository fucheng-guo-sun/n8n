import { describe, it, expect, vi } from 'vitest';
import { enableAutoUnmount, mount } from '@vue/test-utils';
import AgentSessionListItem from '@/features/agents/components/AgentSessionListItem.vue';
import type { SessionTreeRow } from '@/features/agents/utils/session-tree';

vi.mock('@/features/agents/composables/useAgentsN8nChatVariantC', () => ({
	n8nChatOriginLabelKey: () => 'agentSessions.origin.n8nChat',
}));

enableAutoUnmount(afterEach);

function makeRow(overrides: Partial<SessionTreeRow['thread']> = {}): SessionTreeRow {
	return {
		thread: {
			id: 'thread-1',
			agentId: 'agent-1',
			agentName: 'Release Monitor',
			projectId: 'project-1',
			title: 'Monitor staging deployment',
			emoji: null,
			sessionNumber: 1,
			totalPromptTokens: 1000,
			totalCompletionTokens: 200,
			totalCost: 0.005,
			totalDuration: 1200,
			createdAt: '2026-12-14T12:00:00.000Z',
			updatedAt: '2026-12-14T12:05:00.000Z',
			firstMessage: 'Check staging in 30m',
			source: 'chat',
			status: 'waiting',
			nextWakeAt: '2026-12-14T12:30:00.000Z',
			latestActivity: null,
			canContinueInPreview: true,
			parentThreadId: null,
			parentAgentId: null,
			taskId: null,
			testTaskId: null,
			taskStop: null,
			testChat: false,
			failureSummary: null,
			...overrides,
		},
		depth: 0,
		hasChildren: false,
		isLastSibling: true,
		ancestorContinues: [],
	};
}

describe('AgentSessionListItem', () => {
	it('renders the waiting clock icon and scheduled wake time badge for a waiting session', () => {
		const wrapper = mount(AgentSessionListItem, {
			props: {
				row: makeRow(),
				projectId: 'project-1',
				agentId: 'agent-1',
				actions: [],
			},
			global: {
				stubs: {
					RouterLink: { template: '<a><slot /></a>' },
					N8nDropdownMenu: { template: '<div />' },
					N8nIconButton: { template: '<button />' },
					N8nTooltip: { template: '<div><slot /></div>' },
					N8nVisuallyHidden: { template: '<span><slot /></span>' },
					AgentGoldCaseToggle: { template: '<div />' },
					N8nIcon: {
						props: ['icon', 'color'],
						template: '<i :data-icon="icon" :data-color="color" />',
					},
					N8nBadge: {
						template: '<span><slot /></span>',
					},
					N8nText: {
						template: '<span><slot /></span>',
					},
				},
			},
		});

		const clockIcon = wrapper.find('i[data-icon="clock"][data-color="secondary"]');
		expect(clockIcon.exists()).toBe(true);
		const wakeBadge = wrapper.get('[data-test-id="agent-session-wake-pill"]');
		expect(wakeBadge.text()).toContain('Wakes');
		expect(wakeBadge.text()).toContain('Dec 14');
	});
});
