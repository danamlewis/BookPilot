/* Same-page UI for the browser-local transaction bridge. */
window.BookPilotLibraryActions = (() => {
  const waiting = new Map();
  window.addEventListener('message', event => {
    if (event.source !== window || event.origin !== location.origin || event.data?.channel !== 'bookpilot-library-response') return;
    const pending = waiting.get(event.data.id);
    if (!pending) return;
    clearTimeout(pending.timeout); waiting.delete(event.data.id); pending.resolve(event.data.result);
  });
  function bridge(type, token, timeoutMs) {
    return new Promise((resolve, reject) => {
      const id = crypto.randomUUID();
      const timeout = setTimeout(() => {
        waiting.delete(id);
        reject(new Error(type === 'bookpilot-ping' ? 'Install the BookPilot Library Actions extension in Firefox, then refresh this page. No library request was sent.' : 'The library request is taking too long. Check Library activity and your library account before retrying.'));
      }, timeoutMs);
      waiting.set(id, {resolve,timeout});
      window.postMessage({channel:'bookpilot-library-request',id,type,token}, location.origin);
    });
  }
  async function run(itemId, action) {
    const ping = await bridge('bookpilot-ping', null, 1200);
    if (!ping?.ready) throw new Error(ping?.message || 'The BookPilot browser extension is unavailable.');
    const response = await fetch('/api/library-actions/prepare', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({item_id:Number(itemId),action})});
    const intent = await response.json();
    if (!response.ok) throw new Error(intent.error || 'The library request could not be prepared.');
    let result = await bridge('bookpilot-action', intent.token, 240000);
    // Older signed extensions mark HTTP-200 error responses as uncertain even
    // when the library explicitly declined the transaction. Correct only that
    // exact response; timeouts and unconfirmed successes still need review.
    const declined = /^The library declined the request(?: \(([A-Za-z0-9_-]{1,100})\))?\. Check your card, holds\/loan limits, and account\./.exec(result?.message || '');
    if (result?.outcome === 'uncertain' && declined) {
      const corrected = await fetch(`/api/library-actions/${intent.token}/complete`, {
        method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({outcome:'failed',reason:declined[1] || 'LibraryDeclined',explicit_rejection:true})
      });
      if (!corrected.ok) throw new Error('The library declined the request, but BookPilot could not restore the book. Check Library activity.');
      result = {...result,outcome:'failed',message:declined[0]};
    }
    // Signed 0.1.1 already reports this exact code after recording a definite
    // failure. Keep the save policy local so it needs no extension upgrade.
    if (action === 'hold' && result?.outcome === 'failed' && /\(PatronExceededHoldLimit\)/.test(result.message || '')) {
      const saved = await fetch(`/api/arrivals/items/${Number(itemId)}/decision`, {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'save'})});
      if (!saved.ok) throw new Error('Your library hold limit was reached, but BookPilot could not save the book for later. Try Save for later.');
      return {outcome:'saved', message:'Library hold limit reached. Saved for later.'};
    }
    if (!result || !['success','saved','failed','uncertain'].includes(result.outcome)) {
      return {outcome:'uncertain',message:'BookPilot did not receive a library result. Check your library account before retrying.'};
    }
    return result;
  }
  async function getConnection() {
    try { return await bridge('bookpilot-ping', null, 1200); }
    catch { return {ready:false}; }
  }
  async function recordHold(itemId) {
    const response = await fetch(`/api/arrivals/items/${Number(itemId)}/on-hold`, {
      method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'BookPilot could not mark this book on hold.');
    return {outcome:'success', message:`Marked on hold at ${data.activity.library}.`, activity:data.activity};
  }
  function feedback(result, action) {
    const failed = result.outcome === 'failed';
    const uncertain = result.outcome === 'uncertain';
    const message = result.message || 'BookPilot did not receive a library result. Check your library account.';
    const email = /notification email|NotificationEmailRequired/i.test(message);
    const detail = email && failed
      ? 'Set your hold notification email in the library account. If you already placed the hold, select Already on hold at the library you used.'
      : message;
    const label = action === 'hold' ? 'Hold' : 'Borrow';
    return {
      text: (failed ? `${label} unsuccessful. ` : uncertain ? `${label} status unconfirmed. ` : '') + detail,
      error: failed || uncertain || result.outcome === 'error',
      email
    };
  }
  function markHoldPlaced(button) {
    button.textContent = 'Hold placed';
    button.disabled = true;
    button.classList.remove('primary', 'library-primary');
    button.classList.add('library-action-complete');
    button.removeAttribute('aria-busy');
    button.setAttribute('aria-label', 'Hold placed');
  }
  async function checkConnection() { return !!(await getConnection()).ready; }
  return {run, recordHold, feedback, markHoldPlaced, checkConnection, getConnection};
})();
