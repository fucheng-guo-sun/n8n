<script lang="ts" setup>
import { formatTimelineTime } from '../../utils/timeline-time';
import { formatWakeTimestamp } from '../../utils/relative-time';
import {
	N8nAiActivityStepButton,
	N8nAiActivityStepChevron,
	N8nAiActivityStepResultSection,
	N8nAnimatedCollapsibleContent,
	N8nText,
} from '@n8n/design-system';
import { useI18n } from '@n8n/i18n';
import { CollapsibleRoot, CollapsibleTrigger } from 'reka-ui';
import { computed } from 'vue';
import { useTimelineItemExpansion } from '../../composables/useTimelineItemExpansion';
import type { TimelineItem } from '../../session-timeline.types';
import SessionTimelinePill from '../SessionTimelinePill.vue';

const props = defineProps<{
	item: TimelineItem;
	selected: boolean;
	searchQuery?: string;
}>();

const i18n = useI18n();

const reason = computed(() => props.item.wakeupTimer?.reason ?? props.item.content ?? '');

const label = computed(() => {
	const wakeTime = props.item.wakeupTimer?.firedAt ?? props.item.wakeupTimer?.wakeAt;
	if (!wakeTime) return i18n.baseText('agents.chat.toolNames.wakeup');
	return i18n.baseText('agentSessions.waiting.wokeUpAt', {
		interpolate: { time: formatWakeTimestamp(wakeTime) },
	});
});

const canExpand = computed(() => reason.value.trim().length > 0);
const time = computed(() => formatTimelineTime(props.item.timestamp));

const { isOpen } = useTimelineItemExpansion({
	searchQuery: () => props.searchQuery,
	canExpand,
	searchableText: computed(() => `${label.value} ${reason.value}`),
});
</script>

<template>
	<div data-test-id="session-wakeup-item" :class="$style.step">
		<CollapsibleRoot
			:open="canExpand && isOpen"
			:disabled="!canExpand"
			@update:open="isOpen = canExpand && $event"
		>
			<div :class="$style.header">
				<CollapsibleTrigger as-child>
					<N8nAiActivityStepButton
						:class="$style.activityButton"
						size="small"
						:interactive="canExpand"
						:tabindex="canExpand ? undefined : -1"
						:aria-disabled="!canExpand || undefined"
					>
						<template #prefix>
							<span :class="$style.iconContainer">
								<SessionTimelinePill :kind="item.kind" :label="label" />
							</span>
						</template>
						{{ label }}
						<template v-if="canExpand" #suffix>
							<N8nAiActivityStepChevron :open="isOpen" />
						</template>
					</N8nAiActivityStepButton>
				</CollapsibleTrigger>
				<N8nText step="xs" color="text-light" bold :class="$style.time">
					{{ time }}
				</N8nText>
			</div>
			<N8nAnimatedCollapsibleContent v-if="canExpand">
				<N8nAiActivityStepResultSection :class="$style.section">
					<N8nText step="sm" color="text-base" data-test-id="session-wakeup-reason">
						{{ reason }}
					</N8nText>
				</N8nAiActivityStepResultSection>
			</N8nAnimatedCollapsibleContent>
		</CollapsibleRoot>
	</div>
</template>

<style module lang="scss">
.step .activityButton {
	--n8n-ai-activity-step--padding: var(--spacing--2xs);
	--button--color--background-hover: var(--background--hover);
	--button--color--background-active: var(--background--active);
}

.step {
	margin-inline: var(--spacing--2xs);
	--n8n-ai-activity-step--color: var(--text-color--subtle);
}

.header {
	display: flex;
	align-items: center;
	justify-content: space-between;
	gap: var(--spacing--sm);
	padding-inline-end: var(--spacing--2xs);
	text-align: right;
	font-variant-numeric: tabular-nums;

	> button {
		min-width: 0;
	}

	> button:disabled {
		pointer-events: none;
	}
}

.iconContainer {
	display: inline-flex;
	align-items: center;
	justify-content: center;
	width: var(--height--2xs);
	height: var(--height--2xs);
	flex-shrink: 0;
	border-radius: var(--radius);
}

.time {
	flex-shrink: 0;
	white-space: nowrap;
}

.section {
	background-color: transparent;
	border: 0;
	padding-inline: var(--spacing--md);
	margin-block: 0;
}
</style>
