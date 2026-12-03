(() => {
    const button = document.getElementById('updateMenuButton');
    const panel = document.getElementById('updateMenuPanel');
    function setOpen(open) {
        panel.hidden = !open;
        button.setAttribute('aria-expanded', String(open));
    }
    button.addEventListener('click', () => setOpen(panel.hidden));
    document.addEventListener('click', event => {
        if (!event.target.closest('.update-menu')) setOpen(false);
    });
    document.addEventListener('keydown', event => {
        if (event.key === 'Escape' && !panel.hidden) { setOpen(false); button.focus(); }
    });
    panel.addEventListener('keydown', event => {
        const links = [...panel.querySelectorAll('[role="menuitem"]')];
        if (!['ArrowDown','ArrowUp','Home','End'].includes(event.key)) return;
        event.preventDefault();
        const current = links.indexOf(document.activeElement);
        const next = event.key === 'Home' ? 0 : event.key === 'End' ? links.length - 1
            : (current + (event.key === 'ArrowUp' ? -1 : 1) + links.length) % links.length;
        links[next].focus();
    });
    async function refresh() {
        try {
            const response = await fetch('/api/status');
            if (!response.ok) return;
            const status = await response.json();
            const fields = {totalBooks:'total_books',totalAuthors:'total_authors',audiobooks:'audiobooks',ebooks:'ebooks',lastImport:'last_libby_import',lastCatalog:'last_catalog_check',lastPublicLibraries:'last_public_library_check'};
            Object.entries(fields).forEach(([id,key]) => document.getElementById(id).textContent = status[key] ?? '—');
            const checkedAt = status.last_public_library_check_at;
            document.getElementById('lastPublicLibraries').title = checkedAt
                ? 'Most recent successful public-library check: ' + new Date(checkedAt).toLocaleString()
                : 'No successful public-library checks yet';
            const jobs = await fetch('/api/jobs/status');
            if (!jobs.ok) return;
            const {active,job} = await jobs.json();
            document.getElementById('jobStatusText').textContent = job?.message || 'Ready';
            document.getElementById('jobStatusRow').dataset.state = job?.state || 'idle';
            const progress = document.getElementById('jobProgress');
            progress.hidden = !active;
            progress.querySelector('span').style.width = `${job?.percent || 0}%`;
        } catch (error) { console.debug('Header status unavailable', error); }
    }
    refresh();
    document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
    setInterval(() => { if (!document.hidden) refresh(); }, 30000);
})();
