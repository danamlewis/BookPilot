/* Signed-in account totals stay in this page, separate from saved books and wait lists. */
function createSavedHoldCapacity(panel, selectLibrary) {
    const grid = panel.querySelector('[data-holds-grid]');
    const refresh = panel.querySelector('[data-refresh-holds]');
    const status = panel.querySelector('[data-holds-status]');
    const cells = new Map();
    const errors = {signin:'Sign in', card:'Link card', connect:'Connect library', unavailable:'Check failed · My holds'};
    let enabled = false;

    function show(cell, result) {
        const {button, detail, link, name, host} = cell;
        detail.className = '';
        detail.hidden = false;
        link.hidden = true;
        if (result?.status === 'ok' && [result.used, result.limit].every(n => Number.isSafeInteger(n) && n >= 0)) {
            const left = result.limit - result.used;
            detail.textContent = `${result.used}/${result.limit} holds · ${left > 0 ? left + ' open' : 'Full'}`;
            detail.className = left > 0 ? 'open' : 'full';
        } else if (result) {
            const connect = result.status === 'connect';
            detail.textContent = '';
            detail.hidden = true;
            link.hidden = false;
            link.href = connect ? '/library-arrivals/extension' : `https://${host}/account/holds`;
            link.textContent = (errors[result.status] || 'My holds') + ' ↗';
            link.setAttribute('aria-label', `${link.textContent} at ${name}`);
        } else {
            detail.textContent = 'Not checked';
        }
        button.setAttribute('aria-label', (button.disabled ? name : button.title) + (detail.hidden ? '' : ' · ' + detail.textContent));
    }

    function makeCell({host, name}) {
        const box = document.createElement('div');
        box.className = 'saved-holds-cell';
        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'action-btn';
        button.title = `Show books to place on hold at ${name}`;
        const detail = document.createElement('span');
        button.append(name, detail);
        button.addEventListener('click', () => selectLibrary(host));
        const link = document.createElement('a');
        link.target = '_blank';
        link.rel = 'noopener noreferrer';
        box.append(button, link);
        const cell = {host, name, box, button, detail, link};
        show(cell);
        return cell;
    }

    async function check(cell) {
        // A transaction can finish while an earlier account refresh is in flight.
        const request = BookPilotLibraryActions.holdCapacity(cell.host);
        cell.pending = request;
        cell.button.setAttribute('aria-busy', 'true');
        if (!cell.detail.className) {
            cell.link.hidden = true;
            cell.detail.hidden = false;
            cell.detail.textContent = 'Checking…';
        }
        const result = await request;
        if (cell.pending !== request) return;
        cell.pending = null;
        cell.button.removeAttribute('aria-busy');
        show(cell, result || {status:'unavailable'});
    }

    refresh.addEventListener('click', async () => {
        refresh.disabled = true;
        refresh.textContent = 'Refreshing…';
        status.textContent = '';
        try {
            const connection = await BookPilotLibraryActions.getConnection();
            enabled = !!connection?.holdCapacity;
            if (!enabled) {
                const setup = document.createElement('a');
                setup.href = '/library-arrivals/extension';
                setup.textContent = connection?.ready ? 'Update BookPilot Library Actions to 0.1.4 or later' : 'Connect BookPilot Library Actions in Firefox';
                status.append(setup);
                for (const cell of cells.values()) show(cell, {status:'extension'});
                return;
            }
            const started = new Date();
            await Promise.all(Array.from(cells.values(), check));
            status.textContent = 'Checked ' + started.toLocaleString([], {month:'short', day:'numeric', hour:'numeric', minute:'2-digit'});
        } finally {
            refresh.disabled = false;
            refresh.textContent = 'Refresh holds';
        }
    });

    window.addEventListener('bookpilot-account-changed', event => {
        const cell = cells.get(event.detail);
        if (enabled && cell) check(cell);
    });

    return {
        update(libraries, canFilter) {
            panel.hidden = !libraries.length;
            const previous = new Map(cells);
            cells.clear();
            for (const library of libraries) {
                const old = previous.get(library.host);
                const cell = old?.name === library.name ? old : makeCell(library);
                cell.button.disabled = !canFilter;
                cells.set(library.host, cell);
            }
            grid.replaceChildren(...Array.from(cells.values(), cell => cell.box));
        },
        select(host) {
            for (const cell of cells.values()) {
                cell.button.setAttribute('aria-pressed', String(host === cell.host));
            }
        }
    };
}
