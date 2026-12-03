const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const html = fs.readFileSync(path.join(__dirname, '../web/templates/arrivals.html'), 'utf8');
const script = html.match(/<script>\s*([\s\S]*?)<\/script>/)[1];
const elements = new Map();
let visibleDetails = [];
const document = {
  getElementById(id) {
    if (!elements.has(id)) elements.set(id, {value:'', innerHTML:''});
    return elements.get(id);
  },
  querySelectorAll(selector) {
    return selector === '#cards details[data-description-id]' ? visibleDetails : [];
  }
};
const context = vm.createContext({document});
vm.runInContext(script.slice(0, script.indexOf("$('checkAll').onclick")), context);
vm.runInContext(`state.items = [1,2,3].map(id=>({id,title:'Discovery '+id,author:'Mira Calder',
 bucket:'review',libraries:[],subjects:[],format:'ebook'}));`, context);
function render() {
  vm.runInContext('renderCards()', context);
  return document.getElementById('cards').innerHTML;
}
function isOpen(markup, id) {
  return markup.includes(`data-description-id="${id}" open`);
}
assert(!isOpen(render(), 2), 'Descriptions start closed');
// The user opens another book while the Pass request for book 1 is pending.
visibleDetails = [
  {dataset:{descriptionId:'1'},open:false},
  {dataset:{descriptionId:'2'},open:true},
  {dataset:{descriptionId:'3'},open:true}
];
vm.runInContext('state.items = state.items.filter(item=>item.id!==1)', context);
let markup = render();
assert(!markup.includes('Discovery 1'), 'Passed book disappears');
assert(isOpen(markup, 2) && isOpen(markup, 3), 'Other expanded descriptions survive completion');
visibleDetails = [
  {dataset:{descriptionId:'2'},open:false},
  {dataset:{descriptionId:'3'},open:true}
];
markup = render();
assert(!isOpen(markup, 2), 'A description the user closes stays closed');
assert(isOpen(markup, 3), 'Other descriptions remain expanded');
visibleDetails = [];
vm.runInContext("view='saved'", context);
render();
vm.runInContext("view='shortlist'", context);
assert(isOpen(render(), 3), 'Expansion follows book identity across view changes');
console.log('Arrival description state preservation passed.');
