function compareSavedBookAuthorSeries(a, b) {
    return a.author.localeCompare(b.author)
        || Number(!a.series_name) - Number(!b.series_name)
        || (a.series_name || '').localeCompare(b.series_name || '')
        || (a.series_position ?? Infinity) - (b.series_position ?? Infinity)
        || (a.display_title || a.title).localeCompare(b.display_title || b.title)
        || a.format.localeCompare(b.format);
}

/* Persistent per-library availability for saved books. */
function createSavedLibraryAvailability(panel, batch, refreshSavedBooks, checkAllLibraries, markAlreadyRead) {
    const controls = panel.querySelector('[data-availability-controls]');
    const grouped = panel.querySelector('#saved-books-grouped');
    const library = panel.querySelector('[data-availability-library]');
    const filter = panel.querySelector('[data-availability-status]');
    const sort = panel.querySelector('[data-availability-sort]');
    const destination = panel.querySelector('[data-availability-destination]');
    const check = panel.querySelector('[data-availability-check]');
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

    function render() {
        const groups = Object.fromEntries(Object.keys(labels).map(status => [status, []]));
        for (const book of books) {
            const observation = book.library_availability?.[library.value];
            const status = displayStatus(book, observation);
            const entry = {book, observation, status};
            groups.all.push(entry);
            if (status) groups[status].push(entry);
        }
        const selected = filter.value || 'borrow';
        filter.replaceChildren(...Object.entries(labels).map(([value, label]) =>
            new Option(`${label} · ${groups[value].length}`, value)));
        filter.value = selected;
        visible = groups[selected];
        if (sort.value === 'author-series') visible.sort((a, b) => compareSavedBookAuthorSeries(a.book, b.book));
        if (sort.value === 'title') visible.sort((a, b) => a.book.title.localeCompare(b.book.title));
        if (sort.value === 'holds') visible.sort((a, b) =>
            (a.observation?.holds_count ?? Infinity) - (b.observation?.holds_count ?? Infinity));
        if (sort.value === 'checked') visible.sort((a, b) =>
            (a.observation?.checked_at || '').localeCompare(b.observation?.checked_at || ''));
        const count = visible.filter(row => !row.book.library_activity).length;
        check.textContent = count ? `Check these ${count}` : 'Check these books';
        check.disabled = !count || acting;
        destination.disabled = check.disabled;
        const expanded = new Set([...list.querySelectorAll('.saved-row-details[open]')]
            .map(details => details.closest('.saved-batch-row').dataset.book));
        list.replaceChildren(...visible.map(({book, observation, status}) => makeRow(book, observation, status, expanded)));
        if (!visible.length) {
            const empty = document.createElement('li');
            empty.className = 'saved-batch-row';
            empty.textContent = 'No books match this filter.';
            list.append(empty);
        }
    }

    function makeRow(book, observation, selected, expanded) {
        const row = document.createElement('li');
        row.className = 'saved-batch-row';
        row.dataset.title = book.title;
        row.dataset.author = book.author;
        row.dataset.format = book.format;
        row.dataset.book = JSON.stringify([book.title, book.author, book.format]);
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
                  ? `${observation.holds_count} ${observation.holds_count === 1 ? 'hold' : 'holds'}`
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
            action.disabled = acting;
            action.setAttribute('aria-label', `${action.textContent} · ${book.title}`);
            action.addEventListener('click', async () => {
                if (acting) return;
                acting = true;
                render();
                showNotice(selected === 'borrow' ? 'Borrowing…' : 'Placing hold…');
                try {
                    const result = await BookPilotLibraryActions.run(observation.item_id, selected);
                    showNotice(result.message);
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
        }
        const all = document.createElement('button');
        const read = document.createElement('button');
        for (const button of [all, read]) {
            button.type = 'button';
            button.className = 'action-btn saved-inline-action';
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
        localStorage.setItem(preference, library.value);
        destination.value = library.value;
        showNotice('');
        render();
    });
    filter.addEventListener('change', () => {
        if (filter.value === 'all' && sort.value === 'recent') sort.value = 'author-series';
        render();
    });
    sort.addEventListener('change', render);
    check.addEventListener('click', () => {
        const source = filter.value === 'unavailable' ? 'Previously unavailable' : labels[filter.value];
        const label = `${source} at ${library.selectedOptions[0].textContent}`;
        const candidates = visible.filter(row => !row.book.library_activity).map(row => row.book);
        if (batch.startScope(destination.value, candidates, label)) showNotice('');
        else showNotice('Wait for the current library check to finish.');
    });

    return {update(libraries, savedBooks) {
        books = savedBooks.filter(book => ['ebook', 'audiobook'].includes(book.format));
        panel.hidden = false;
        controls.hidden = !libraries.length || !books.length;
        grouped.hidden = !controls.hidden && savedBooks.length === books.length;
        if (controls.hidden) grouped.open = true;
        selectLibrary(library, libraries, library.value || localStorage.getItem(preference) ||
            localStorage.getItem('bookpilotSavedBatchLibrary'));
        selectLibrary(destination, libraries, destination.value || library.value);
        render();
    }};
}
