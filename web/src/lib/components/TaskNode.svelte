<script lang="ts">
	import { Handle, Position, type NodeProps } from '@xyflow/svelte';
	import type { TaskNode } from '../flow';
	import TaskTile from './TaskTile.svelte';

	/** A task as a Svelte Flow node: its tile, with a pipe in and a pipe out. */
	let { data }: NodeProps<TaskNode & { data: { onSelect?: (task: string) => void } }> = $props();
</script>

<Handle type="target" position={Position.Left} isConnectable={false} />
<TaskTile name={data.name} runner={data.runner} state={data.state} onSelect={data.onSelect} />
<Handle type="source" position={Position.Right} isConnectable={false} />
