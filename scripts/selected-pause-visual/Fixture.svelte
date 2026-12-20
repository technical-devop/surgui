<script lang="ts">
  import QueueScreen from '../../src/lib/QueueScreen.svelte';
  import type { QueueItem } from '../../src/lib/queue/types';
  import type { SelectedPauseTarget } from '../../src/lib/queue/selected-pause';

  const items: QueueItem[] = [
    { id: 'fixture-a', name: 'SYNTHETIC duplicate', status: 'active', bytesDone: 25, bytesTotal: 100, speedBps: 1024, addedAt: 101, selectedPauseGenerationReliable: true },
    { id: 'fixture-b', name: 'SYNTHETIC duplicate', status: 'queued', bytesDone: 0, bytesTotal: 100, speedBps: 0, addedAt: 102, selectedPauseGenerationReliable: true },
    { id: 'fixture-c', name: 'SYNTHETIC third', status: 'paused', bytesDone: 50, bytesTotal: 100, speedBps: 0, addedAt: 103, selectedPauseGenerationReliable: true },
  ];
  type Result = { id: string; addedAt: number; name: string; status: 'acknowledged' | 'unconfirmed' | 'not-attempted' };
  let available = $state(true);
  let selectedPause = $state<{ running: boolean; previousConnection?: boolean; results: Result[] } | null>(null);
  const calls: SelectedPauseTarget[][] = [];
  const results: Result[] = [
    { id: 'fixture-a', addedAt: 101, name: 'SYNTHETIC duplicate', status: 'acknowledged' },
    { id: 'fixture-b', addedAt: 102, name: 'SYNTHETIC duplicate', status: 'unconfirmed' },
    { id: 'fixture-c', addedAt: 103, name: 'SYNTHETIC third', status: 'not-attempted' },
  ];
  (window as any).visualFixture = {
    calls,
    setState(state: string) {
      if (state === 'running') selectedPause = { running: true, results: [] };
      else if (state === 'results') selectedPause = { running: false, results };
      else if (state === 'previous') selectedPause = { running: false, previousConnection: true, results };
      else if (state === 'unavailable') { available = false; selectedPause = null; }
      else throw new Error('Unknown fixture state');
    },
  };
</script>

<div class="fixture-banner" role="note">SYNTHETIC TEST FIXTURE — native-like props only; no daemon connected</div>
<QueueScreen {items} mode="native" selectedPauseAvailable={available} {selectedPause} connectionKey="fixture-epoch" onPauseSelected={(targets) => calls.push(targets)} />

<style>
  .fixture-banner { padding: 8px; text-align: center; background: #382b00; color: #fff; font: 14px sans-serif; }
</style>
