/* Library sessions and addresses read from OverDrive stay in Firefox. */
globalThis.BookPilotOverDrive = (() => {
  function destination(ticket) {
    const u = new URL(ticket.url);
    if (u.protocol !== 'https:' || !/^[a-z0-9-]+\.overdrive\.com$/.test(u.hostname) || u.port || u.username || u.password || u.search || u.hash || u.pathname !== `/media/${ticket.media_id}` || !/^\d+$/.test(ticket.media_id) || !['borrow','hold'].includes(ticket.action)) {
      throw new Error('Invalid library transaction destination.');
    }
    return u;
  }
  async function holdCapacity(host, fetcher = fetch) {
    if (typeof host !== 'string' || !/^[a-z0-9-]+\.overdrive\.com$/.test(host)) return {status:'unavailable'};
    const root = 'https://' + host;
    const options = {credentials:'include', cache:'no-store', redirect:'manual', signal:AbortSignal.timeout(20000)};
    const signedOut = response => response.type === 'opaqueredirect' || [401,403].includes(response.status);
    try {
      const page = await fetcher(root + '/account/holds', options);
      if (signedOut(page)) return {status:'signin'};
      if (!page.ok) return {status:'unavailable'};
      const html = await page.text();
      if (/window\.OverDrive\.isAuthenticated\s*=\s*false\s*;/.test(html)) return {status:'signin'};
      if (!/window\.OverDrive\.isAuthenticated\s*=\s*true\s*;/.test(html)) return {status:'unavailable'};
      if (/window\.OverDrive\.hasLinkedCards\s*=\s*false\s*;/.test(html)) return {status:'card'};
      const csrf = new DOMParser().parseFromString(html, 'text/html').querySelector('input#csrf')?.value;
      const headers = {'X-Requested-With':'XMLHttpRequest', Accept:'application/json'};
      if (csrf) headers['csrf-token'] = csrf;
      // OverDrive's account summary includes holds placed outside this browser.
      // A media item's holdsCount is the title's entire wait list.
      const response = await fetcher(root + '/rest/account/limits', {...options, headers});
      if (signedOut(response)) return {status:'signin'};
      if (!response.ok) return {status:'unavailable'};
      const result = JSON.parse(await response.text());
      const {holdsCount:used, holdsLimit:limit} = result.data || {};
      if (result.error || result.errorCode || result.success === false ||
          ![used, limit].every(n => Number.isSafeInteger(n) && n >= 0)) return {status:'unavailable'};
      return {status:'ok', used, limit};
    } catch {
      return {status:'unavailable'};
    }
  }
  function validEmail(value) {
    return typeof value === 'string' && value.length <= 254 && /^[^\s@<>"\\]+@[^\s@<>"\\]+\.[^\s@<>"\\]+$/.test(value);
  }
  async function perform(ticket, fetcher = fetch, savedEmail) {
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
        if (code === 'PatronExceededHoldLimit' || (code === 'NotificationEmailRequired' && response.status < 500)) error.code = code;
        error.definite = !!error.code || (response.ok && !!code) || response.status >= 400 && response.status < 500;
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
        async function patronEmail() {
          const {data, raw} = await get('/patron/email', {headers, redirect:'error', signal:AbortSignal.timeout(15000)});
          const address = typeof data === 'string' ? data.trim() : raw.trim();
          if (!address || address === 'null') return '';
          if (!validEmail(address)) throw new Error('Could not verify the library’s notification email. Check your library sign-in.');
          return address;
        }
        async function place(email) {
          if (!validEmail(email)) throw new Error('Save a hold notification email in BookPilot Settings, then try again.');
          submitted = true;
          return get('/media/hold', {method:'POST', redirect:'error', signal:AbortSignal.timeout(30000),
            headers:{...headers, 'Content-Type':'application/json'},
            body:JSON.stringify({mediaId:id,email,isMobile:false,languageCode:doc.documentElement.lang || 'en'})});
        }
        let existing = '', placed;
        try {
          existing = await patronEmail();
          if (existing) placed = await place(existing);
        } catch (error) {
          // A definite missing-email response is the only rejection that can
          // lead to a new, user-confirmed submission. Never retry a timeout.
          if (error.code !== 'NotificationEmailRequired') throw error;
          submitted = false;
        }
        let fallback;
        if (!placed) {
          fallback = await savedEmail?.(existing);
          placed = await place(fallback);
        }
        // A successful status with HTML (e.g. a sign-in screen) is never success.
        if (!placed.data || typeof placed.data !== 'object') throw new Error('The library returned an unexpected result. Check your holds before retrying.');
        const checked = await get(`/media/hold/${id}`, {headers, redirect:'error', signal:AbortSignal.timeout(20000)}).catch(() => null);
        if (!checked?.data || typeof checked.data !== 'object' || !('holdListPosition' in checked.data)) throw new Error('The request was sent, but its hold status could not be confirmed. Check your library holds before retrying.');
        if (fallback) {
          // The hold is confirmed. A failed email check must never undo it
          // or encourage the reader to submit the hold a second time.
          let remembered = false;
          try {
            let current = await patronEmail();
            if (!current) {
              const body = new URLSearchParams({email:fallback, autoCheckout:'false'});
              await get('/media/holds/edit/' + id, {method:'PUT', redirect:'error', signal:AbortSignal.timeout(15000),
                headers:{...headers, 'Content-Type':'application/x-www-form-urlencoded'}, body:body.toString()});
              current = await patronEmail();
            }
            remembered = current === fallback;
          } catch {}
          const detail = remembered ? 'The library saved your notification email.' :
            'Your email was sent with this hold. The library’s default email could not be verified.';
          return {outcome:'success', message:'Hold placed at ' + ticket.library + '. Saved to To Read. ' + detail};
        }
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
      if (ticket.action === 'hold' && error.code === 'NotificationEmailRequired') {
        return {outcome:'failed',message:'The library rejected the notification email. Check the address in BookPilot Settings.'};
      }
      const outcome = submitted && !error.definite ? 'uncertain' : 'failed';
      if (outcome === 'uncertain' && ticket.action === 'hold') {
        return {outcome, message:'The hold may have succeeded. Check your library holds and Library activity before trying again.'};
      }
      return {outcome, ...(ticket.action === 'hold' && error.code === 'PatronExceededHoldLimit' ? {reason:error.code} : {}), message:outcome === 'uncertain' ? `${error.message} The request may have succeeded; it is saved in Library activity for review. Do not submit again until you check your account.` : error.message};
    }
  }
  return {destination, perform, holdCapacity, validEmail};
})();
