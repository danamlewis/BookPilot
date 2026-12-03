async function importSavedLibraryBatch() {
    const cacheKey = 'bookpilotSavedBatchResults';
    const saved = JSON.parse(sessionStorage.getItem(cacheKey) || 'null');
    if (!saved?.library || !saved.rows?.length || saved.importedAvailability) return null;
    const response = await fetch('/api/books-to-read/import-library-results', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({library: saved.library, rows: saved.rows})
    });
    if (!response.ok) throw new Error('Could not import the previous library results.');
    const result = await response.json();
    saved.importedAvailability = true;
    sessionStorage.setItem(cacheKey, JSON.stringify(saved));
    return result;
}

/* Browse saved books in small batches against one configured library. */
function createSavedLibraryBatch(panel, lookup, refreshSavedBooks) {
    const batchSize = 10;
    const preference = 'bookpilotSavedBatchLibrary';
    const cacheKey = 'bookpilotSavedBatchResults';
    const destinationLabel = panel.querySelector('[data-batch-destination]');
    const check = panel.querySelector('[data-batch-check]');
    const scopeLabel = panel.querySelector('[data-batch-scope-label]');
    const close = panel.querySelector('[data-batch-close]');
    const status = panel.querySelector('[data-batch-status]');
    const range = panel.querySelector('[data-batch-range]');
    const results = panel.querySelector('[data-batch-results]');
    const held = panel.querySelector('[data-batch-held]');
    const heldList = held.querySelector('ul');
    const other = panel.querySelector('[data-batch-other]');
    const details = other.closest('details');
    const key = book => JSON.stringify([book.title, book.author, book.format]);

    let books = [];
    let selected = localStorage.getItem(preference) || '';
    let checked = new Set();
    let rows = new Map();
    let eligible = new Set();
    let busy = false;
    let restored = false;
    let scope = null;
    let scopeName = '';
    let libraries = new Map();
    let active = false;

    const candidates = () => scope ? books.filter(book => scope.has(key(book))) : books;
    const remaining = () => candidates().filter(book => !checked.has(key(book)));

    function updateControls() {
        const count = Math.min(batchSize, remaining().length);
        panel.hidden = !active;
        close.disabled = busy;
        destinationLabel.textContent = libraries.get(selected) || '';
        scopeLabel.textContent = scopeName;
        scopeLabel.hidden = !scopeName;
        check.disabled = busy || !selected || !candidates().length;
        check.hidden = !busy && !count;
        if (!busy) check.textContent = `Check next ${count}`;
        results.querySelectorAll('button').forEach(button => {
            button.disabled = busy || button.dataset.finished === 'true' || !eligible.has(button.dataset.book);
        });
    }

    function clearResults() {
        results.replaceChildren();
        heldList.replaceChildren();
        held.open = false;
        held.hidden = true;
        other.replaceChildren();
        details.open = false;
        details.hidden = true;
        range.textContent = '';
    }

    function reset() {
        checked.clear();
        rows.clear();
        clearResults();
        const count = candidates().length;
        status.textContent = count ? `${count} to look up` : 'No saved books to look up';
        updateControls();
        remember();
    }

    function remember() {
        try {
            sessionStorage.setItem(cacheKey, JSON.stringify({
                library: selected, rows: [...rows.values()], status: status.textContent,
                range: range.textContent, otherOpen: details.open, importedAvailability: true, scope: scope && [...scope], scopeName, active
            }));
        } catch {}
    }

    function updateOtherResults() {
        details.hidden = !other.children.length;
        details.querySelector('summary').textContent = `Other results · ${other.children.length}`;
    }

    function updateHeldResults() {
        const count = heldList.children.length;
        held.hidden = !count;
        held.querySelector('summary').textContent = `Holds placed · ${count}`;
    }

    function restore() {
        let saved;
        try { saved = JSON.parse(sessionStorage.getItem(cacheKey)); } catch {}
        if (saved?.library !== selected || !Array.isArray(saved.rows) || !saved.scope || saved.active === false) return;
        scope = Array.isArray(saved.scope) ? new Set(saved.scope) : null;
        scopeName = scope ? saved.scopeName || '' : '';
        for (const entry of saved.rows) {
            if (!entry?.book || (!eligible.has(key(entry.book)) && !entry.outcome)) continue;
            if (eligible.has(key(entry.book))) delete entry.outcome;
            rows.set(key(entry.book), entry);
            checked.add(key(entry.book));
            if (entry.match) appendMatch(entry);
            else appendOther(entry.book, entry.result);
        }
        active = true;
        status.textContent = saved.status || 'Last checked results';
        range.textContent = saved.range || '';
        updateHeldResults();
        updateOtherResults();
        details.open = !details.hidden && saved.otherOpen;
    }

    function update(options, savedBooks) {
        books = [...new Map(savedBooks.map(book => [key(book), book])).values()];
        eligible = new Set(books.map(key));
        libraries = new Map(options.map(({host, name}) => [host, name]));
        if (!restored) {
            restored = true;
            if (libraries.has(selected)) restore();
        }
        if (active && !libraries.has(selected)) {
            active = false;
            reset();
        }
        updateControls();
    }

    function makeRow(book, message) {
        const row = document.createElement('li');
        row.className = 'saved-batch-row';
        const info = document.createElement('div');
        const title = document.createElement('strong');
        title.textContent = book.display_title || book.title;
        const format = document.createElement('span');
        format.className = 'saved-library-muted';
        format.textContent = `${book.author} · ${book.format === 'audiobook' ? 'Audiobook' : 'Ebook'}`;
        info.append(title, format);
        const label = document.createElement('span');
        label.className = 'batch-status';
        label.textContent = message;
        row.append(info, label);
        return {row, label};
    }

    function appendOther(book, result) {
        const message = {
            not_found: 'No exact match',
            unconfirmed: 'Match not confirmed',
            matched: 'Unavailable for hold or borrow'
        }[result?.status] || 'Could not check';
        const {row} = makeRow(book, message);
        if (result?.search_url) {
            const link = document.createElement('a');
            link.href = result.search_url;
            link.target = '_blank';
            link.rel = 'noopener noreferrer';
            link.textContent = 'Search ↗';
            link.setAttribute('aria-label', `Search for ${book.title} at this library`);
            row.append(link);
        }
        other.append(row);
    }

    function appendMatch(entry) {
        const {book, match, outcome} = entry;
        const action = match.available ? 'borrow' : 'hold';
        const message = match.available ? 'Ready to borrow' : match.holds_count == null ? 'Wait list unknown'
            : `${match.holds_count} ${match.holds_count === 1 ? 'hold' : 'holds'}`;
        const {row, label} = makeRow(book, message);
        label.classList.toggle('available', match.available);
        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'action-btn';
        button.dataset.book = key(book);
        button.dataset.libraryAction = action;
        button.disabled = busy;
        button.textContent = action === 'hold' ? 'Place hold' : 'Borrow';
        button.setAttribute('aria-label', `${button.textContent} · ${book.title}`);
        function finish(result) {
            button.dataset.finished = 'true';
            button.hidden = true;
            if (action === 'hold' && result === 'success') row.dataset.holdPlaced = key(book);
            label.textContent = result === 'uncertain' ? 'Check Library activity'
                : action === 'hold' ? 'Hold placed' : 'Borrowed';
            label.classList.toggle('available', result === 'success');
        }
        if (outcome) finish(outcome);
        button.addEventListener('click', async () => {
            if (busy || !eligible.has(key(book))) return;
            busy = true;
            updateControls();
            const original = button.textContent;
            button.textContent = action === 'hold' ? 'Placing hold…' : 'Borrowing…';
            status.textContent = `${button.textContent} ${book.title}`;
            try {
                const result = await BookPilotLibraryActions.run(match.item_id, action);
                status.textContent = result.message;
                if (result.outcome === 'success' || result.outcome === 'uncertain') {
                    entry.outcome = result.outcome;
                    finish(entry.outcome);
                    if (!remaining().length) groupPlacedHolds();
                    await refreshSavedBooks();
                }
            } catch (error) {
                status.textContent = error.message;
            } finally {
                button.textContent = original;
                busy = false;
                updateControls();
                remember();
            }
        });
        row.append(button);
        const destination = row.dataset.holdPlaced && entry.holdGrouped ? heldList : results;
        destination.append(row);
    }

    details.addEventListener('toggle', remember);
    close.addEventListener('click', () => {
        active = false;
        scope = null;
        scopeName = '';
        reset();
        const trigger = panel.parentElement.querySelector('[data-availability-check]');
        (trigger.disabled ? panel.parentElement.querySelector('#saved-availability-heading') : trigger).focus();
    });

    function groupPlacedHolds() {
        const placed = results.querySelectorAll('[data-hold-placed]');
        if (!placed.length) return;
        placed.forEach(row => {
            rows.get(row.dataset.holdPlaced).holdGrouped = true;
            heldList.append(row);
        });
        held.open = false;
        updateHeldResults();
        remember();
    }

    function startScope(host, selectedBooks, label) {
        if (busy || !libraries.has(host)) return false;
        selected = host;
        active = true;
        localStorage.setItem(preference, host);
        scope = new Set(selectedBooks.map(key));
        scopeName = label;
        reset();
        panel.scrollIntoView({block: 'start'});
        destinationLabel.focus({preventScroll: true});
        check.click();
        return true;
    }

    check.addEventListener('click', async () => {
        if (busy || !selected || !remaining().length) return;
        groupPlacedHolds();
        const pending = remaining();
        const batch = pending.slice(0, batchSize);
        const total = checked.size + pending.length;
        const host = selected;
        localStorage.setItem(preference, host);
        busy = true;
        check.textContent = 'Checking…';
        updateControls();
        for (const [index, book] of batch.entries()) {
            status.textContent = `Checking ${index + 1} of ${batch.length}…`;
            let result;
            try {
                const data = await lookup(book, host);
                result = data.libraries[0];
            } catch {
                // A failed response still belongs to this batch.
            }
            if (selected !== host) {
                busy = false;
                reset();
                return;
            }
            checked.add(key(book));
            const matches = result?.matches || [];
            // A ready copy is the most useful exact match. Otherwise show the
            // holdable copy with the shortest known queue.
            const match = matches.find(item => item.available) || matches
                .filter(item => item.holdable)
                .sort((left, right) => (left.holds_count ?? Infinity) - (right.holds_count ?? Infinity))[0];
            if (match) {
                const entry = {book, match:{item_id:match.item_id, available:match.available, holds_count:match.holds_count}};
                rows.set(key(book), entry);
                appendMatch(entry);
            } else {
                rows.set(key(book), {book, result:result && {status:result.status, search_url:result.search_url}});
                appendOther(book, result);
            }
            status.textContent = 'Last checked results';
            range.textContent = `${checked.size} of ${total} checked`;
            remember();
        }
        updateOtherResults();
        busy = false;
        updateControls();
        const available = [...results.querySelectorAll('button:not(:disabled)')];
        const holdable = available.filter(button => button.dataset.libraryAction === 'hold').length;
        status.textContent = `${holdable} can be held · ${available.length - holdable} ready to borrow`;
        range.textContent = `${checked.size} of ${total} checked`;
        remember();
        await refreshSavedBooks();
    });

    return {update, startScope};
}
