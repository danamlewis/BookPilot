(async () => {
  const output = document.getElementById('libraries'), status = document.getElementById('status');
  try {
    const response = await fetch('http://127.0.0.1:5000/api/arrivals');
    if (!response.ok) throw new Error('Open the regular BookPilot server on port 5000 first.');
    const data = await response.json(), seen = new Set();
    output.textContent = '';
    for (const source of data.sources) {
      const url = new URL(source.url);
      if (!/^[a-z0-9-]+\.overdrive\.com$/.test(url.hostname) || seen.has(url.origin)) continue;
      seen.add(url.origin);
      const origins = [url.origin + '/*'], row = document.createElement('div'), name = document.createElement('strong'), button = document.createElement('button');
      row.className = 'library'; name.textContent = source.name;
      const connected = await browser.permissions.contains({origins});
      button.textContent = connected ? 'Connected' : 'Connect library'; button.disabled = connected;
      const check = document.createElement('button'), session = document.createElement('small');
      check.textContent = 'Check sign-in'; check.disabled = !connected;
      check.onclick = async () => {
        check.disabled = true; session.textContent = 'Checking session…';
        try {
          const response = await fetch(url.origin + '/account/holds', {credentials:'include',cache:'no-store',signal:AbortSignal.timeout(15000)});
          const html = await response.text();
          session.textContent = response.ok && /window\.OverDrive\.isAuthenticated\s*=\s*true\s*;/.test(html)
            ? 'Signed in · ready for library actions' : 'Not signed in · sign in to this library in Firefox';
        } catch { session.textContent = 'Session could not be checked. Try again.'; }
        finally { check.disabled = false; }
      };

      button.onclick = async () => {
        try { if (await browser.permissions.request({origins})) {button.textContent='Connected';button.disabled=true;check.disabled=false;status.textContent='Connected. Refresh BookPilot, then use Borrow or Place a hold.';} }
        catch {status.textContent='Firefox could not grant library access. Try again.';}
      };
      row.append(name, document.createElement('br'), button, document.createTextNode(' '), check, session); output.append(row);
    }
    if (!seen.size) output.textContent = 'Add a library search in BookPilot first.';
  } catch (error) {output.textContent=error.message;}
})();
