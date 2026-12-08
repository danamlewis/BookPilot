const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

const html = fs.readFileSync(path.join(__dirname, '../web/templates/arrivals.html'), 'utf8');
const script = html.match(/<script>\s*([\s\S]*?)<\/script>/)[1];
const definitions = script.slice(0, script.indexOf("$('checkAll').onclick"));
const elements = new Map();
const document = {
  getElementById(id) {
    if (!elements.has(id)) elements.set(id, {value:'', hidden:false, innerHTML:'', textContent:''});
    return elements.get(id);
  },
  querySelectorAll() { return []; }
};
const context = vm.createContext({document});
vm.runInContext(definitions, context);
vm.runInContext(`
state.items = [
 {id:1,title:'First discovery',author:'Mira Calder',bucket:'review',baseline_bucket:'review',experimental_bucket:'review',
  score:80,baseline_score:30,experimental_score:40,first_seen:'2026-10-14',libraries:[],subjects:[],format:'ebook'},
 {id:2,title:'Second discovery',author:'Orin Vale',bucket:'review',baseline_bucket:'review',experimental_bucket:'review',
  score:60,baseline_score:50,experimental_score:90,first_seen:'2026-10-13',libraries:[],subjects:[],format:'ebook'},
 {id:3,title:'Excluded discovery',author:'Celia Moss',bucket:'excluded',baseline_bucket:'excluded',experimental_bucket:'excluded',
  score:100,baseline_score:100,experimental_score:100,first_seen:'2026-10-14',libraries:[],subjects:[],format:'ebook'}
];
view = 'other';
`, context);

function render(sort) {
  document.getElementById('sort').value = sort;
  vm.runInContext('renderCards()', context);
  return document.getElementById('cards').innerHTML;
}
for (const [sort, first, second] of [
  ['match','First discovery','Second discovery'],
  ['experimental','Second discovery','First discovery'],
  ['baseline','Second discovery','First discovery'],
  ['match','First discovery','Second discovery']
]) {
  const cards = render(sort);
  assert(cards.indexOf(first) < cards.indexOf(second), `${sort} sorts correctly`);
  assert(!cards.includes('Excluded discovery'), `${sort} retains explicit exclusions`);
}
assert(html.includes('<option value="experimental">Experimental ranking</option>'));
console.log('Arrival comparison sorts and exclusions passed.');
