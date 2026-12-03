(() => {
if (location.port !== "5000") return;
// Only request IDs and one-use BookPilot intents cross this bridge.
window.addEventListener('message', async event => {
  if (event.source !== window || event.origin !== location.origin || event.data?.channel !== 'bookpilot-library-request') return;
  const {id, type, token} = event.data;
  if (typeof id !== 'string' || id.length > 100 || !['bookpilot-ping','bookpilot-action'].includes(type)) return;
  let result;
  try { result = await browser.runtime.sendMessage({type,token}); }
  catch { result = {outcome:'failed',message:'The BookPilot browser extension is unavailable. Reload the extension and refresh BookPilot.'}; }
  window.postMessage({channel:'bookpilot-library-response',id,result}, location.origin);
});

})();
