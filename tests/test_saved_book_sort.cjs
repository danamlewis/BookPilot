const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const html = fs.readFileSync('web/templates/index.html', 'utf8');
const start = html.indexOf('        function savedBookStage(');
const end = html.indexOf('        // Load books to read', start);
const scope = vm.createContext({});
vm.runInContext(html.slice(start, end), scope);
const books = [
    {title: 'Old save', author: 'Mira Calder', saved_at: '2026-10-01T12:00:00'},
    {title: 'Unknown date', author: 'Orin Vale', saved_at: null},
    {title: 'New save', author: 'Celia Moss', saved_at: '2026-10-22T12:00:00'},
];
books.sort(scope.compareSavedBookRecency);
assert.deepEqual(books.map(book => book.title), ['New save', 'Old save', 'Unknown date']);
assert(html.includes("['recent', 'Most recently added']"));
assert(html.includes("button.className = `sort-btn${savedBooksSort === value ? ' active' : ''}`"));
assert(html.includes("button.setAttribute('aria-pressed', String(savedBooksSort === value))"));
console.log('Saved books sort newest first across authors; missing dates sort last.');

for (const status of ['requested', 'confirmed']) {
    const held = {library_activity: {action: 'hold', status, label: status === 'requested' ? 'Hold requested' : 'On hold'}};
    assert.equal(scope.savedBookStage(held), status === 'requested' ? 'Hold requested' : 'On hold');
    assert.equal(scope.savedBookIsToLookUp(held), false);
}
assert.equal(scope.savedBookIsToLookUp({library_activity: {action: 'borrow', label: 'Borrowed'}}), false);
assert.equal(scope.savedBookIsToLookUp({library_activity: {action: 'borrow', label: 'Borrow requested'}}), false);
assert.equal(scope.savedBookIsToLookUp({library_activity: null}), true);
assert.equal(scope.savedBookStage({}), 'To look up');
console.log('Pending and confirmed holds appear in separate groups; recent saves exclude all active library activity.');
