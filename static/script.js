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
