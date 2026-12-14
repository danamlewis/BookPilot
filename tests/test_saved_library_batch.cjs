const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const html = fs.readFileSync('web/templates/index.html', 'utf8');
assert.equal(html.match(/<ul [^>]*data-availability-books/g)?.length, 1);
assert.doesNotMatch(html, /id="saved-library-batch"|data-batch-results/);

class Element {
    children = [];
    dataset = {};
    value = '';
    set selectedIndex(index) { this.value = this.children[index]?.value || ""; }
    append(...nodes) {
        for (const node of nodes) node.parent = this;
        this.children.push(...nodes);
    }
    replaceChildren(...nodes) { this.children = []; this.append(...nodes); }
    replaceWith(node) {
        const siblings = this.parent.children;
        siblings[siblings.indexOf(this)] = node;
        node.parent = this.parent;
    }
    addEventListener(type, callback) { this[type] = callback; }
    setAttribute() {}
    focus() {}
    querySelectorAll() { return []; }
    querySelector() { return null; }
}

const storage = new Map();
const scope = vm.createContext({
    sessionStorage: {
        getItem:key => storage.get(key) ?? null,
        setItem:(key, value) => storage.set(key, value),
        removeItem:key => storage.delete(key)
    },
    localStorage: {getItem:() => null, setItem() {}},
    document: {createElement:() => new Element()},
    Option: class { constructor(label, value) { this.value = value; } },
    createSavedHoldCapacity:() => ({select() {}, update() {}})
});
for (const name of ['batch', 'availability']) {
    vm.runInContext(fs.readFileSync('web/static/saved-library-' + name + '.js', 'utf8'), scope);
}

const host = 'north.overdrive.com';
const libraries = [{name:'North', host}];
const books = Array.from({length:14}, (_, i) => ({
    title:'Story ' + i, author:'Mira Calder', format:'ebook',
    library_availability:{[host]:{status:'hold', item_id:i+1, holds_count:8}}
}));
const calls = [];
async function lookup(book, destination) {
    calls.push([book.title, destination]);
    if (book === books[2]) throw Error('Lookup failed');
    const matches = [
        {holdable:true, holds_count:null, item_id:41},
        {holdable:true, holds_count:0, item_id:42}
    ];
    if (book === books[0]) matches.push({available:true, holds_count:2, item_id:43});
    return {libraries:[{status:'matched', matches}]};
}

function openPage() {
    const elements = {};
    const panel = {querySelector:selector => elements[selector] ||= new Element()};
    const ui = name => panel.querySelector('[data-availability-' + name + ']');
    ui('status').value = 'hold';
    scope.createSavedLibraryAvailability(panel, lookup).update(libraries, books);
    return ui;
}

(async () => {
    storage.set('bookpilotSavedBatchResults', JSON.stringify({
        library:host, rows:[{}], importedAvailability:true
    }));
    assert.equal(await scope.importSavedLibraryBatch(), null);
    let ui = openPage();
    assert.equal(ui('check').textContent, 'Check these 14');
    const list = ui('books');
    await ui('check').click();
    assert.equal(ui('books'), list);
    assert.equal(list.children.length, 14);
    assert.equal(list.children[0].children[2].textContent, 'Borrow');
    assert.equal(books[0].library_availability[host].item_id, 43);
    assert.equal(list.children[1].children[1].textContent, 'Wait list · 0');
    assert.equal(books[1].library_availability[host].item_id, 42);
    assert.equal(list.children[2].children[1].textContent, 'Check failed');
    assert.equal(ui('status').value, 'check');
    assert.equal(ui('progress').textContent, '10 of 14 checked · 1 failed');
    assert.equal(ui('check').textContent, 'Check next 4');
    assert.equal(scope.restoreSavedCheck([]), null);

    // Reload and sort between groups. Do not repeat earlier books or check a newly held book.
    books[11].library_activity = {action:'hold', label:'Hold requested'};
    books.splice(12, 1);
    ui = openPage();
    ui('sort').value = 'title';
    ui('sort').change();
    await ui('check').click();
    assert.deepEqual(calls, books.filter(b => !b.library_activity).map(b => [b.title, host]));
    assert.equal(ui('progress').textContent, '12 of 12 checked · 1 failed');
    assert.equal(scope.restoreSavedCheck(libraries), null);
    ui('finish').click();
    assert.equal(ui('status').value, 'hold');
    assert.equal(ui('books').children.length, 10);
    assert.equal(ui('progress').textContent, '');
    console.log('Saved library checks refresh one list and resume without duplicate lookups.');
})().catch(error => { console.error(error); process.exitCode = 1; });
