(() => {
if (location.port !== "5000") return;
const pendingActions = new Set();
// Keep the address out of page messages. Only the original tab can approve its use.
browser.runtime.onMessage.addListener((message, sender) => {
  if (sender.id !== browser.runtime.id || message?.type !== 'bookpilot-confirm-hold-email' ||
      !pendingActions.has(message.token)) return;
  return Promise.resolve(window.confirm(
    `Send your saved BookPilot email to ${message.host} to place a hold on “${message.title}”?\n\n` +
    'This library needs a notification address and may save it for future holds. Cancel to leave the book off hold.'
  ));
});
// Account checks accept a library host only. Transactions require one-use intents.
window.addEventListener('message', async event => {
  if (event.source !== window || event.origin !== location.origin || event.data?.channel !== 'bookpilot-library-request') return;
  const {id, type, token, host} = event.data;
  if (typeof id !== 'string' || id.length > 100 || !['bookpilot-ping','bookpilot-action','bookpilot-hold-capacity'].includes(type)) return;
  let result;
  if (type === 'bookpilot-action') pendingActions.add(token);
  try { result = await browser.runtime.sendMessage({type,token,host}); }
  catch { result = {outcome:'failed',message:'The BookPilot browser extension is unavailable. Reload the extension and refresh BookPilot.'}; }
  finally { if (type === 'bookpilot-action') pendingActions.delete(token); }
  window.postMessage({channel:'bookpilot-library-response',id,result}, location.origin);
});

})();
