const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

class Element {
    children = [];
    attributes = {};
    append(...children) { this.children.push(...children); }
    replaceChildren(...children) { this.children = children; }
    setAttribute(key, value) { this.attributes[key] = value; }
    removeAttribute(key) { delete this.attributes[key]; }
    addEventListener(type, callback) { this[type] = callback; }
}

(async () => {
    const grid = new Element(), refresh = new Element(), status = new Element();
    const panel = {querySelector:selector => ({
        '[data-holds-grid]':grid, '[data-refresh-holds]':refresh, '[data-holds-status]':status
    })[selector]};
    const window = new Element(), calls = [];
    const libraries = ['North', 'West'].map(name => ({name, host:name.toLowerCase()+'.overdrive.com'}));
    const [north, west] = libraries.map(l => l.host);
    const results = new Map([[north,{status:'ok',used:6,limit:10}], [west,{status:'ok',used:5,limit:5}]]);
    let connected = false, selected;
    const scope = vm.createContext({
        window, document:{createElement:()=>new Element()},
        BookPilotLibraryActions:{
            getConnection:async () => ({ready:true,holdCapacity:connected}),
            holdCapacity:async host => { calls.push(host); return results.get(host); }
        }
    });
    vm.runInContext(fs.readFileSync('web/static/saved-hold-capacity.js','utf8'),scope);
    const dashboard = scope.createSavedHoldCapacity(panel, host => {selected = host;});
    dashboard.update(libraries,true);
    const [[first,link],[second]] = grid.children.map(cell => cell.children);
    const count = button => button.children[1].textContent;
    assert.equal(count(first),'Not checked');
    await refresh.click();
    assert.equal(calls.length,0);
    assert.match(status.children[0].textContent,/Update/);
    assert.equal(link.href,'https://north.overdrive.com/account/holds');

    connected = true;
    await refresh.click();
    assert.deepEqual(calls,[north,west]);
    assert.equal(count(first),'6/10 holds · 4 open');
    assert.equal(count(second),'5/5 holds · Full');
    first.click();
    assert.equal(selected,north);
    dashboard.select(selected);
    assert.equal(first.attributes['aria-pressed'],'true');
    assert.equal(second.attributes['aria-pressed'],'false');

    // A late response started before a hold must not replace the newer total.
    let finish;
    results.set(north,new Promise(resolve => {finish=resolve;}));
    const pending = refresh.click();
    await new Promise(resolve=>setImmediate(resolve));
    assert(refresh.disabled);
    assert.equal(count(first),'6/10 holds · 4 open');
    results.set(north,{status:'ok',used:9,limit:10});
    window['bookpilot-account-changed']({detail:north});
    dashboard.update(libraries,true);
    finish({status:'ok',used:6,limit:10});
    await pending;
    assert.deepEqual(calls,[north,west,north,west,north]);
    assert.equal(count(first),'9/10 holds · 1 open');
    assert.equal(refresh.disabled,false);
    results.set(north,{status:'signin'});
    await refresh.click();
    assert.equal(count(first),'');
    assert.equal(link.hidden,false);
    assert.match(link.textContent,/Sign in/);
    assert.equal(count(second),'5/5 holds · Full');
    dashboard.update([],false);
    assert(panel.hidden);
    console.log('Hold capacity dashboard refresh, selection, unavailable accounts and late responses passed.');
})().catch(error => {console.error(error); process.exitCode=1;});
