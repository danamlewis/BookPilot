/* Library requests run inside the browser. Cookies and email never reach BookPilot. */
globalThis.BookPilotOverDrive = (() => {
  function destination(ticket) {
    const u = new URL(ticket.url);
    if (u.protocol !== 'https:' || !/^[a-z0-9-]+\.overdrive\.com$/.test(u.hostname) || u.port || u.username || u.password || u.search || u.hash || u.pathname !== `/media/${ticket.media_id}` || !/^\d+$/.test(ticket.media_id) || !['borrow','hold'].includes(ticket.action)) {
      throw new Error('Invalid library transaction destination.');
    }
    return u;
  }
  async function perform(ticket, fetcher = fetch) {
    const u = destination(ticket), root = u.origin, id = ticket.media_id;
    let submitted = false;
    async function get(path, options = {}) {
      const response = await fetcher(root + path, {credentials:'include', cache:'no-store', redirect:'follow', signal:AbortSignal.timeout(45000), ...options});
      const end = new URL(response.url || root + path);
      if (end.origin !== root || /sign-in|signin|login/.test(end.pathname) || [401,403].includes(response.status)) { const error = new Error(`You’re not signed in to ${ticket.library}, or the session expired. Sign in to that library in this browser, then try again.`); error.definite = true; throw error; }
      const raw = await response.text();
      let data = null;
      try { data = JSON.parse(raw); } catch {}
      if (!response.ok || data?.errorCode || data?.error) {
        const code = data?.errorCode;
        // Display only a short code; never relay account fields or raw authenticated HTML.
        const suffix = typeof code === 'string' && /^[A-Za-z0-9_-]{1,100}$/.test(code) ? ` (${code})` : '';
        const error = new Error(`The library declined the request${suffix}. Check your card, holds/loan limits, and account.`);
        error.code = code === 'PatronExceededHoldLimit' ? code : undefined;
        error.definite = !!error.code || response.status >= 400 && response.status < 500;
        throw error;
      }
      return {raw, data, response};
    }
    try {
      const page = await get(`/media/${id}`);
      if (!/window\.OverDrive\.isAuthenticated\s*=\s*true\s*;/.test(page.raw)) throw new Error(`You’re not signed in to ${ticket.library}. Sign in to that library in this browser, then try again.`);
      if (/window\.OverDrive\.hasLinkedCards\s*=\s*false\s*;/.test(page.raw)) throw new Error(`Link your library card at ${ticket.library} before placing a hold or borrowing.`);
      const doc = new DOMParser().parseFromString(page.raw, 'text/html');
      const csrf = doc.querySelector('input#csrf')?.value;
      if (!csrf) throw new Error('The library did not provide a session token. Refresh your library sign-in and try again.');
      const headers = {'csrf-token':csrf, 'X-Requested-With':'XMLHttpRequest', Accept:'application/json'};
      if (ticket.action === 'hold') {
        const emailResult = await get('/patron/email', {headers});
        const email = typeof emailResult.data === 'string' ? emailResult.data : emailResult.raw.trim();
        if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) throw new Error('Set your hold notification email in the library account first, then try again.');
        submitted = true;
        const placed = await get('/media/hold', {method:'POST', redirect:'error', headers:{...headers, 'Content-Type':'application/json'}, body:JSON.stringify({mediaId:id,email,isMobile:false,languageCode:doc.documentElement.lang || 'en'})});
        // A successful status with HTML (e.g. a sign-in screen) is never success.
        if (!placed.data || typeof placed.data !== 'object') throw new Error('The library returned an unexpected result. Check your holds before retrying.');
        const checked = await get(`/media/hold/${id}`, {headers});
        if (!checked.data || typeof checked.data !== 'object' || !('holdListPosition' in checked.data)) throw new Error('The request was sent, but its hold status could not be confirmed. Check your library holds before retrying.');
      } else {
        const periods = (await get(`/patron/media/lendingPeriods/${id}`, {headers})).data;
        const choices = Array.isArray(periods) ? periods.filter(p=>Number(p.lendingPeriod)>0 && ['days','minutes'].includes(p.units)) : [];
        const period = choices.find(p=>p.isPreferredLendingPeriod) || (choices.length === 1 ? choices[0] : null);
        if (!period) throw new Error('Choose a preferred borrowing period in your library account first, then try again.');
        const body = new URLSearchParams({lendingPeriod:String(period.lendingPeriod), units:period.units, isMobile:'false'});
        submitted = true;
        const borrowed = await get(`/media/borrow/${id}`, {method:'POST',redirect:'error',headers:{...headers,'Content-Type':'application/x-www-form-urlencoded'},body:body.toString()});
        if (!borrowed.data?.expires || Number.isNaN(Date.parse(borrowed.data.expires))) throw new Error('The loan request was sent, but its result could not be confirmed. Check your library loans before retrying.');
      }
      return {outcome:'success', message:ticket.action === 'hold' ? `Hold placed at ${ticket.library}. Saved to To Read.` : `Borrowed from ${ticket.library}. Saved to To Read.`};
    } catch (error) {
      const outcome = submitted && !error.definite ? 'uncertain' : 'failed';
      return {outcome, ...(ticket.action === 'hold' && error.code === 'PatronExceededHoldLimit' ? {reason:error.code} : {}), message:outcome === 'uncertain' ? `${error.message} The request may have succeeded; it is saved in Library activity for review. Do not submit again until you check your account.` : error.message};
    }
  }
  return {destination, perform};
})();
