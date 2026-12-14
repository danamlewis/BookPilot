async function importSavedLibraryBatch() {
    const cacheKey = 'bookpilotSavedBatchResults';
    let saved;
    try { saved = JSON.parse(sessionStorage.getItem(cacheKey)); } catch { return null; }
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

// The server stores each observation. Keep only the unfinished queue in this tab.
const savedCheckKey = book => JSON.stringify([book.title, book.author, book.format]);
const savedCheckStorage = 'bookpilotAvailabilityQueue';
const savedCheckSize = 10;

function rememberSavedCheck(batch) {
    try {
        if (batch && batch.next < batch.keys.length) {
            sessionStorage.setItem(savedCheckStorage, JSON.stringify(batch));
        } else {
            sessionStorage.removeItem(savedCheckStorage);
        }
    } catch {}
}

function restoreSavedCheck(libraries) {
    try {
        const batch = JSON.parse(sessionStorage.getItem(savedCheckStorage));
        if (libraries.some(option => option.host === batch?.host) && Array.isArray(batch.keys) &&
            batch.keys.every(key => typeof key === 'string') && Number.isInteger(batch.failed) &&
            Number.isInteger(batch.next) && batch.next >= 0 && batch.next < batch.keys.length) return batch;
    } catch {}
    return null;
}

// Mirror library_availability.best_match so the row can change as each reply arrives.
function savedCheckObservation(result) {
    const matches = result?.matches || [];
    const shortest = (a, b) => (a.holds_count ?? Infinity) - (b.holds_count ?? Infinity);
    const match = matches.filter(m => m.available).sort(shortest)[0] ||
        matches.filter(m => m.holdable).sort(shortest)[0];
    return {
        status: match ? (match.available ? 'borrow' : 'hold') :
            result?.status === 'matched' ? 'unavailable' : result?.status || 'error',
        checked_at: new Date().toISOString(), holds_count: match?.holds_count, item_id: match?.item_id,
        search_url: result?.search_url
    };
}

async function runSavedCheck(batch, currentBooks, lookup, update) {
    let remaining = savedCheckSize;
    while (remaining && batch.next < batch.keys.length) {
        const key = batch.keys[batch.next];
        const book = currentBooks.get(key);
        if (!book || book.library_activity) {
            batch.keys.splice(batch.next, 1);
            continue;
        }
        let data;
        try { data = await lookup(book, batch.host); } catch { /* Display a failed check on this row. */ }
        const observation = savedCheckObservation(data?.libraries?.[0]);
        batch.next++;
        remaining--;
        if (observation.status === 'error') batch.failed++;
        if (!update(key, observation, data?.library_activity)) return;
        rememberSavedCheck(batch);
    }
    rememberSavedCheck(batch);
}
