// HX-Trigger payloads from the server come in via the standard event name
// — we just relay them as `toast` window events for the Alpine listener.
document.body.addEventListener('toast', (evt) => {
  window.dispatchEvent(new CustomEvent('toast', { detail: evt.detail }));
});

// Surface a generic toast whenever HTMX gets a non-2xx response so the user
// always knows something went wrong, even if the route didn't shape a fragment.
document.body.addEventListener('htmx:responseError', (evt) => {
  const xhr = evt.detail.xhr;
  const msg = (xhr.responseText || '').replace(/<[^>]+>/g, '').trim().slice(0, 220) ||
              `Request failed (${xhr.status})`;
  window.dispatchEvent(new CustomEvent('toast', { detail: { type: 'error', msg } }));
});
