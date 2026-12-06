document.querySelectorAll('.share').forEach(button => {
  button.addEventListener('click', async () => {
    const status = document.querySelector('.copy-result');
    try {
      await navigator.clipboard.writeText(window.location.href);
      if (status) status.textContent = '✓ Ссылка скопирована';
    } catch (error) {
      if (status) status.textContent = 'Не удалось скопировать автоматически. Скопируйте адрес страницы из браузера.';
    }
  });
});


// A current-season snapshot or shirt number may finish loading after the
// initial HTML response. Update the profile automatically when that happens.
// This endpoint reads local SQLite caches only and does not spend API quota.
(() => {
  const tag = document.getElementById('footballstats-refresh-watch');
  if (!tag) return;
  let initial;
  try { initial = JSON.parse(tag.textContent); } catch { return; }
  if (!Number.isInteger(initial.season)) return;
  const playerId = window.location.pathname.match(/^\/footballer\/(\d+)\/?$/)?.[1];
  if (!playerId) return;
  const loading = document.getElementById('footballstats-loading');
  if (loading) loading.hidden = false;
  const url = `/api/player-refresh/${playerId}?season=${initial.season}&watch_number=${Boolean(initial.watch_number)}`;
  let attempts = 0;
  let busy = false;
  const timer = window.setInterval(async () => {
    if (document.hidden || busy) return;
    if (++attempts > 24) {
      window.clearInterval(timer);
      if (loading) loading.hidden = true;
      return;
    }
    if (attempts >= 3 && loading) loading.hidden = true;
    busy = true;
    try {
      const response = await fetch(url, { cache: 'no-store' });
      if (!response.ok) return;
      const state = await response.json();
      const changed =
        (initial.watch_pitch && state.pitch && state.pitch !== initial.pitch) ||
        (initial.watch_national && state.national && state.national !== initial.national) ||
        (initial.watch_number && state.number && state.number !== initial.number);
      if (changed) {
        window.clearInterval(timer);
        if (loading) loading.hidden = true;
        window.location.reload();
      }
    } catch { /* A temporary network error must not break the profile. */ }
    finally { busy = false; }
  }, 4000);
})();
