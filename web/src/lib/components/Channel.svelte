<script lang="ts">
	/**
	 * The channel along the bottom of every page: the sewer's own water,
	 * flowing as fast as the plant is busy. A trickle when nothing runs,
	 * rushing when many tasks do.
	 */
	let { running }: { running: number } = $props();

	const speed = $derived(running === 0 ? 'trickle' : running < 10 ? 'flowing' : 'rushing');
	// One wave period, drawn twice so the loop is seamless.
	const wave = (amp: number, len: number, phase: number) => {
		let d = `M 0 ${12 + phase}`;
		for (let x = 0; x < 2400; x += len) {
			d += ` q ${len / 4} ${-amp} ${len / 2} 0 t ${len / 2} 0`;
		}
		return `${d} V 60 H 0 Z`;
	};
	// The same surface as an open line, for the scum riding on it.
	const surface = (amp: number, len: number, phase: number) =>
		wave(amp, len, phase).replace(/ V 60 H 0 Z$/, '');
</script>

<div class="channel" aria-hidden="true">
	<div class="water" data-speed={speed}>
		<svg class="far" viewBox="0 0 2400 60" preserveAspectRatio="none">
			<path d={wave(7, 150, 4)} />
		</svg>
		<svg class="near" viewBox="0 0 2400 60" preserveAspectRatio="none">
			<path d={wave(9, 240, 12)} />
			<path class="scum" d={surface(9, 240, 13)} />
		</svg>
	</div>
</div>

<style>
	.channel {
		position: fixed;
		inset: auto 0 0 0;
		height: var(--channel-h);
		pointer-events: none;
		z-index: 2;
		overflow: hidden;
		/* The channel's lip: a worn concrete edge. */
		border-top: 1px solid var(--channel-lip);
	}
	.water {
		position: absolute;
		inset: 0;
		background: linear-gradient(180deg, var(--water-deep), color-mix(in srgb, var(--water-deep) 60%, black));
	}
	svg {
		position: absolute;
		left: 0;
		bottom: 0;
		width: 200%;
		height: 100%;
		animation: flow var(--flow) linear infinite;
	}
	.far path {
		fill: var(--water);
		opacity: 0.7;
	}
	.near path {
		fill: var(--water-near);
		fill-opacity: 0.85;
		stroke: var(--water-glint);
		stroke-width: 1.2;
		stroke-opacity: 0.8;
		vector-effect: non-scaling-stroke;
	}
	/* Foam and scum, in clumps along the surface. */
	.near path.scum {
		fill: none;
		stroke: var(--scum, #c9c89a);
		stroke-width: 2.5;
		stroke-opacity: 0.55;
		stroke-dasharray: 1 7 4 11 2 23 6 9;
		stroke-linecap: round;
	}
	.far {
		animation-duration: calc(var(--flow) * 1.6);
	}
	[data-speed='trickle'] {
		--flow: 30s;
	}
	[data-speed='flowing'] {
		--flow: 11s;
	}
	[data-speed='rushing'] {
		--flow: 4s;
	}
	@keyframes flow {
		to {
			transform: translateX(-50%);
		}
	}
</style>
