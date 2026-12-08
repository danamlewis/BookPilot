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
      return {ready:true, version:browser.runtime.getManifest().version, protocol:1, installation};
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
    let result;
    try {
      const url = BookPilotOverDrive.destination(ticket);
      if (!await browser.permissions.contains({origins:[url.origin + '/*']})) result = {outcome:'failed',message:`Connect ${ticket.library} using the BookPilot extension toolbar button first.`};
      else result = await BookPilotOverDrive.perform(ticket);
    } catch (error) { result = {outcome:'failed',message:error.message}; }
    try {
      const completed = await local(path + '/complete', {outcome:result.outcome, reason:result.reason});
      if (completed.saved_for_later) result = {outcome:'saved', message:`Hold limit reached at ${ticket.library}. Saved for later.`};
    }
    catch { return {outcome:'uncertain',message:'The library request finished, but BookPilot could not record its result. Check your library account before retrying. No request was sent a second time.'}; }
    return result;
  } catch (error) { return {outcome:'failed',message:error.message}; }
});
