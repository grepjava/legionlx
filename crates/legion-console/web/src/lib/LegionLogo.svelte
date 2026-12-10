<script lang="ts">
  let { size = 26 }: { size?: number } = $props();
  const uid = Math.random().toString(36).slice(2, 8);
</script>

<svg
  xmlns="http://www.w3.org/2000/svg"
  viewBox="0 0 64 64"
  width={size}
  height={size}
  aria-hidden="true"
  class="legion-logo"
>
  <defs>
    <linearGradient id="shield-{uid}" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="#38bdf8" />
      <stop offset="55%" stop-color="#2563eb" />
      <stop offset="100%" stop-color="#1e3a8a" />
    </linearGradient>
    <linearGradient id="edge-{uid}" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="#bae6fd" stop-opacity="0.85" />
      <stop offset="100%" stop-color="#1d4ed8" stop-opacity="0.4" />
    </linearGradient>
  </defs>
  <path
    d="M32 5 L55 16.5 L55 47.5 L32 59 L9 47.5 L9 16.5 Z"
    fill="url(#shield-{uid})"
    stroke="url(#edge-{uid})"
    stroke-width="2"
    stroke-linejoin="round"
  />
  <path
    d="M23 19 H30 V39 H44 V45 H23 Z"
    fill="#f8fafc"
  />
  <rect x="34" y="19" width="10" height="5" rx="1.5" fill="#bae6fd" />
  <rect x="34" y="27" width="10" height="5" rx="1.5" fill="#7dd3fc" />
</svg>
