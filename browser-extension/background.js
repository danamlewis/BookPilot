function bookPilotOrigin(sender) {
  const u = new URL(sender.url || '');
  if (u.protocol !== 'http:' || !['127.0.0.1','localhost'].includes(u.hostname) || u.port !== '5000' || sender.frameId !== 0) throw new Error('This extension only accepts requests from local BookPilot.');
  return u.origin;
}
browser.runtime.onMessage.addListener(async (message, sender) => {
  try {
    const origin = bookPilotOrigin(sender);
    if (message?.type === 'bookpilot-ping') {
      let installation = 'unknown';
      try { installation = (await browser.management.getSelf()).installType; } catch {}
      return {ready:true, version:browser.runtime.getManifest().version, protocol:1, installation, holdCapacity:true, holdEmailFallback:true};
    }
    if (message?.type === 'bookpilot-hold-capacity') {
      const host = message.host;
      if (typeof host !== 'string' || !/^[a-z0-9-]+\.overdrive\.com$/.test(host)) return {status:'unavailable'};
      if (!await browser.permissions.contains({origins:['https://' + host + '/*']})) return {status:'connect'};
      return BookPilotOverDrive.holdCapacity(host);
    }
    if (message?.type !== 'bookpilot-action' || !/^[A-Za-z0-9_-]{40,60}$/.test(message.token || '')) throw new Error('Invalid BookPilot request.');
    async function local(path, body) {
      const response = await fetch(origin + path, {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body || {}),signal:AbortSignal.timeout(15000)});
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || 'BookPilot could not record the library result.');
      return data;
    }
    const path = '/api/library-actions/' + message.token;
    const ticket = await local(path + '/claim');
    let result, host;
    async function savedEmail(rejected) {
      let address;
      try {
        const response = await fetch(origin + '/api/settings/hold-email', {
          cache:'no-store', redirect:'error', signal:AbortSignal.timeout(10000)
        });
        if (!response.ok) throw new Error();
        address = (await response.json()).email;
      } catch {
        throw new Error('Could not read the hold notification email from BookPilot Settings. No hold was placed.');
      }
      if (!BookPilotOverDrive.validEmail(address)) {
        throw new Error('Save a hold notification email in BookPilot Settings, then try again.');
      }
      if (address === rejected) throw new Error('The library rejected your saved notification email. Check the address in BookPilot Settings.');
      const expires = Date.now() + 90000;
      let approved, timer;
      try {
        const answer = browser.tabs.sendMessage(sender.tab.id, {
          type:'bookpilot-confirm-hold-email', token:message.token, host, title:ticket.title
        }, {frameId:0});
        approved = await Promise.race([answer, new Promise(resolve => {
          timer = setTimeout(() => resolve(null), 90000);
        })]);
      } catch {
        throw new Error('Could not confirm email sharing. Refresh BookPilot and try again. No hold was placed.');
      } finally { clearTimeout(timer); }
      if (approved === null || Date.now() >= expires) throw new Error('Email confirmation expired. No hold was placed. Try again.');
      if (approved !== true) throw new Error('Hold canceled. Your saved BookPilot email was not sent.');
      return address;
    }
    try {
      const url = BookPilotOverDrive.destination(ticket);
      host = url.hostname;
      if (!await browser.permissions.contains({origins:[url.origin + '/*']})) result = {outcome:'failed',message:`Connect ${ticket.library} using the BookPilot extension toolbar button first.`};
      else result = await BookPilotOverDrive.perform(ticket, fetch, savedEmail);
    } catch (error) { result = {outcome:'failed',message:error.message}; }
    try {
      const completed = await local(path + '/complete', {outcome:result.outcome, reason:result.reason});
      if (completed.saved_for_later) result = {outcome:'saved', message:`Hold limit reached at ${ticket.library}. Saved for later.`};
    }
    catch { return {host,outcome:'uncertain',message:'The library request finished, but BookPilot could not record its result. Check your library account before retrying. No request was sent a second time.'}; }
    return {...result, host};
  } catch (error) { return {outcome:'failed',message:error.message}; }
});
