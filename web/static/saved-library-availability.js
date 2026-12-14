function compareSavedBookAuthorSeries(a, b) {
    return a.author.localeCompare(b.author)
        || Number(!a.series_name) - Number(!b.series_name)
        || (a.series_name || '').localeCompare(b.series_name || '')
        || (a.series_position ?? Infinity) - (b.series_position ?? Infinity)
        || (a.display_title || a.title).localeCompare(b.display_title || b.title)
        || a.format.localeCompare(b.format);
}

/* Persistent per-library availability for saved books. */
function createSavedLibraryAvailability(panel, lookup, refreshSavedBooks, checkAllLibraries, markAlreadyRead) {
    const controls = panel.querySelector('[data-availability-controls]');
    const grouped = panel.querySelector('#saved-books-grouped');
    const library = panel.querySelector('[data-availability-library]');
    const filter = panel.querySelector('[data-availability-status]');
    const sort = panel.querySelector('[data-availability-sort]');
    const destination = panel.querySelector('[data-availability-destination]');
    const check = panel.querySelector('[data-availability-check]');
    const progress = panel.querySelector('[data-availability-progress]');
    const finish = panel.querySelector('[data-availability-finish]');
    const list = panel.querySelector('[data-availability-books]');
    const notice = panel.querySelector('[data-availability-notice]');
    const labels = {
        all: 'All saved books', borrow: 'Ready to borrow', hold: 'Can place hold',
        unavailable: 'Unavailable', needs_check: 'Needs check', on_hold: 'On hold', borrowed: 'Borrowed'
    };
    const reasons = {
        not_found: 'No match found', unavailable: 'Found, unavailable',
        error: 'Check failed', unconfirmed: 'Match not confirmed'
    };
    const preference = 'bookpilotSavedAvailabilityLibrary';
    let books = [];
    let visible = [];
    let acting = false;
    let checking = false;
    let batch = null;
    let initialized = false;
    const currentBooks = new Map();
    const capacity = createSavedHoldCapacity(panel.querySelector('[data-hold-capacity]'), host => {
        library.value = host;
        filter.value = 'hold';
        library.dispatchEvent(new Event('change'));
        list.scrollTop = 0;
    });

    function selectLibrary(select, libraries, preferred) {
        select.replaceChildren(...libraries.map(({host, name}) => new Option(name, host)));
        select.value = preferred;
        if (!select.value) select.selectedIndex = 0;
    }

    function displayStatus(book, observation) {
        if (book.library_activity) {
            const activity = book.library_activity;
            if (!activity.url || new URL(activity.url, location.origin).hostname !== library.value) return null;
            return activity.action === 'hold' ? 'on_hold' : 'borrowed';
        }
        if (['borrow', 'hold'].includes(observation?.status)) return observation.status;
        if (['not_found', 'unavailable'].includes(observation?.status)) return 'unavailable';
        return 'needs_check';
    }

    function showNotice(message) {
        notice.textContent = message;
        notice.hidden = !message;
    }

    function clearCheck() {
        if (filter.value === 'check') filter.value = batch?.source || 'borrow';
        batch = null;
        rememberSavedCheck(null);
        progress.textContent = '';
    }

    function updateProgress() {
        if (!batch) return;
        const failed = batch.failed ? ` · ${batch.failed} failed` : '';
        progress.textContent = `${batch.next} of ${batch.keys.length} checked${failed}`;
    }

    function render() {
        const groups = Object.fromEntries(Object.keys(labels).map(status => [status, []]));
        const scope = new Set(batch?.keys);
        if (batch) groups.check = [];
        for (const book of books) {
            const observation = book.library_availability?.[library.value];
            const status = displayStatus(book, observation);
            const entry = {book, observation, status};
            groups.all.push(entry);
            if (status) groups[status].push(entry);
            if (scope.has(savedCheckKey(book))) groups.check.push(entry);
        }
        // Keep changed titles in view even when they stop matching the original
        // filter, e.g. when a wait-listed book becomes ready to borrow.
        const selected = batch?.scoped ? 'check' : filter.value || 'borrow';
        filter.replaceChildren(...Object.entries(groups).map(([value, rows]) =>
            new Option(`${labels[value] || 'This check'} · ${rows.length}`, value)));
        filter.value = selected;
        capacity.select(selected === 'hold' ? library.value : null);
        visible = groups[selected];
        if (sort.value === 'author-series') visible.sort((a, b) => compareSavedBookAuthorSeries(a.book, b.book));
        if (sort.value === 'title') visible.sort((a, b) => a.book.title.localeCompare(b.book.title));
        if (sort.value === 'holds') visible.sort((a, b) =>
            (a.observation?.holds_count ?? Infinity) - (b.observation?.holds_count ?? Infinity));
        if (sort.value === 'checked') visible.sort((a, b) =>
            (a.observation?.checked_at || '').localeCompare(b.observation?.checked_at || ''));
        const count = visible.filter(row => !row.book.library_activity).length;
        const next = batch ? Math.min(savedCheckSize, batch.keys.length - batch.next) : 0;
        check.textContent = checking ? 'Checking…' : next ? `Check next ${next}` :
            !count ? 'Check these books' : batch ? `Recheck ${count}` : `Check these ${count}`;
        check.disabled = checking || acting || (!count && !next);
        destination.disabled = check.disabled;
        finish.hidden = !batch || checking;
        finish.textContent = next ? 'End check' : 'Done';
        updateProgress();
        const scrollTop = list.scrollTop;
        const expanded = new Set([...list.querySelectorAll('.saved-row-details[open]')]
            .map(details => details.closest('.saved-batch-row').dataset.book));
        list.replaceChildren(...visible.map(({book, observation, status}) => makeRow(book, observation, status, expanded)));
        if (!visible.length) {
            const empty = document.createElement('li');
            empty.className = 'saved-batch-row';
            empty.textContent = 'No books match this filter.';
            list.append(empty);
        }
        list.scrollTop = scrollTop;
    }

    function makeRow(book, observation, selected, expanded) {
        const row = document.createElement('li');
        row.className = 'saved-batch-row';
        row.dataset.title = book.title;
        row.dataset.author = book.author;
        row.dataset.format = book.format;
        row.dataset.book = savedCheckKey(book);
        const info = document.createElement('div');
        const title = document.createElement('strong');
        title.textContent = book.display_title || book.title;
        const meta = document.createElement('span');
        meta.className = 'saved-library-muted';
        const metadata = [book.author, book.format === 'audiobook' ? 'Audiobook' : 'Ebook'];
        if (sort.value === 'author-series' && book.series_name) {
            metadata.push(book.series_position != null ? `${book.series_name} · #${book.series_position}` : book.series_name);
        }
        meta.textContent = metadata.join(' · ');
        const metaLine = document.createElement('div');
        metaLine.className = 'saved-row-meta';
        metaLine.append(meta);
        info.append(title, metaLine);
        const state = document.createElement('span');
        state.className = 'batch-status';
        const activity = book.library_activity;
        state.textContent = activity ? `${activity.label}${!selected && activity.library ? ` · ${activity.library}` : ''}`
            : reasons[observation?.status] ||
              (selected === 'hold' && observation.holds_count != null
                  ? `Wait list · ${observation.holds_count}`
                  : observation ? labels[selected] : 'Not checked');
        if (observation) {
            const checked = document.createElement('small');
            checked.className = 'saved-library-muted';
            checked.textContent = observation.checked_at
                ? new Date(observation.checked_at).toLocaleDateString()
                : 'Check date unavailable';
            state.append(document.createElement('br'), checked);
        }
        row.append(info, state);
        if (activity?.status === 'confirmed' && activity.action === 'hold') {
            const completed = document.createElement('button');
            completed.type = 'button';
            completed.className = 'action-btn';
            BookPilotLibraryActions.markHoldPlaced(completed);
            row.append(completed);
        }
        if (!activity && observation?.item_id && ['borrow', 'hold'].includes(selected)) {
            const action = document.createElement('button');
            action.type = 'button';
            action.className = 'action-btn';
            action.textContent = selected === 'borrow' ? 'Borrow' : 'Place hold';
            action.disabled = acting || checking;
            action.setAttribute('aria-label', `${action.textContent} · ${book.title}`);
            action.addEventListener('click', async () => {
                if (acting || checking) return;
                acting = true;
                render();
                showNotice(selected === 'borrow' ? 'Borrowing…' : 'Placing hold…');
                try {
                    const result = await BookPilotLibraryActions.run(observation.item_id, selected);
                    BookPilotLibraryActions.showResult(notice, result, selected);
                    if (result.outcome === 'success' && selected === 'hold') {
                        book.library_activity = result.activity || {action:'hold', status:'confirmed', label:'On hold', url:observation.url};
                        BookPilotLibraryActions.markHoldPlaced(action);
                    }
                    await refreshSavedBooks();
                } catch (error) {
                    showNotice(error.message);
                } finally {
                    acting = false;
                    render();
                }
            });
            row.append(action);
        } else if (!activity && observation?.search_url) {
            const link = document.createElement('a');
            link.href = observation.search_url;
            link.target = '_blank';
            link.rel = 'noopener noreferrer';
            link.textContent = 'Search ↗';
            link.setAttribute('aria-label', `Search for ${book.title} at this library`);
            row.append(link);
        }
        const all = document.createElement('button');
        const read = document.createElement('button');
        for (const button of [all, read]) {
            button.type = 'button';
            button.className = 'action-btn saved-inline-action';
            button.disabled = checking;
        }
        all.textContent = 'Check all libraries';
        all.setAttribute('aria-label', `Check all libraries for ${book.title}`);
        all.addEventListener('click', () => checkAllLibraries(all));
        read.textContent = 'Already read';
        read.setAttribute('aria-label', `Mark ${book.title} already read`);
        read.dataset.action = 'already-read';
        read.addEventListener('click', () => markAlreadyRead(book.format, book.title, book.author));
        metaLine.append(all, read);
        const story = book.story || book.research?.story || book.reason;
        if (story) {
            const details = document.createElement('details');
            details.className = 'saved-row-details';
            details.open = expanded.has(row.dataset.book);
            const summary = document.createElement('summary');
            summary.textContent = 'Description';
            const description = document.createElement('p');
            description.className = 'saved-book-story';
            description.textContent = story;
            details.append(summary, description);
            metaLine.append(details);
        }
        const output = document.createElement('div');
        output.className = 'saved-library-results saved-row-lookup';
        output.setAttribute('aria-live', 'polite');
        row.append(output);
        return row;
    }

    library.addEventListener('change', () => {
        clearCheck();
        localStorage.setItem(preference, library.value);
        destination.value = library.value;
        showNotice('');
        render();
    });
    filter.addEventListener('change', () => {
        if (filter.value === 'check') batch.scoped = true;
        else clearCheck();
        if (filter.value === 'all' && sort.value === 'recent') sort.value = 'author-series';
        render();
    });
    sort.addEventListener('change', render);
    destination.addEventListener('change', () => {
        clearCheck();
        render();
    });
    finish.addEventListener('click', () => {
        clearCheck();
        render();
        (check.disabled ? filter : check).focus();
    });
    check.addEventListener('click', async () => {
        if (checking || acting) return;
        if (!batch || batch.next === batch.keys.length) {
            const keys = [...new Set(visible.filter(row => !row.book.library_activity)
                .map(row => savedCheckKey(row.book)))];
            if (!keys.length) return;
            const host = destination.value;
            batch = {host, keys, next:0, failed:0, source:batch?.source || filter.value,
                scoped:host !== library.value || filter.value === 'check'};
            library.value = host;
            localStorage.setItem(preference, host);
            rememberSavedCheck(batch);
        }
        const active = batch;
        checking = true;
        showNotice('');
        render();
        try {
            await runSavedCheck(active, currentBooks, lookup, (key, observation, activity) => {
                const book = currentBooks.get(key);
                if (book) {
                    (book.library_availability ||= {})[active.host] = observation;
                    if (activity) book.library_activity = activity;
                }
                if (batch !== active) return false;
                updateProgress();
                if (!book) return true;
                const status = displayStatus(book, observation);
                if (active.source !== 'all' && active.source !== status) active.scoped = true;
                const row = [...list.children].find(node => node.dataset.book === key);
                if (row) {
                    const expanded = new Set(row.querySelector('details[open]') ? [key] : []);
                    row.replaceWith(makeRow(book, observation, status, expanded));
                }
                return true;
            });
        } finally {
            checking = false;
            render();
        }
    });

    return {update(libraries, savedBooks) {
        books = savedBooks.filter(book => ['ebook', 'audiobook'].includes(book.format));
        currentBooks.clear();
        books.forEach(book => currentBooks.set(savedCheckKey(book), book));
        if (!initialized) {
            initialized = true;
            batch = restoreSavedCheck(libraries);
            if (batch && !Object.hasOwn(labels, batch.source)) clearCheck();
            if (batch) batch.scoped = true;
        }
        if (batch && !libraries.some(option => option.host === batch.host)) clearCheck();
        panel.hidden = false;
        controls.hidden = !libraries.length || !books.length;
        capacity.update(libraries, !controls.hidden);
        grouped.hidden = !controls.hidden && savedBooks.length === books.length;
        if (controls.hidden) grouped.open = true;
        selectLibrary(library, libraries, batch?.host || library.value || localStorage.getItem(preference) ||
            localStorage.getItem('bookpilotSavedBatchLibrary'));
        selectLibrary(destination, libraries, destination.value || library.value);
        render();
    }};
}
