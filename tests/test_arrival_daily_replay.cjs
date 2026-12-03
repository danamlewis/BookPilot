const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const script=fs.readFileSync('web/templates/arrivals.html','utf8').match(/<script>\s*([\s\S]*?)<\/script>/)[1];
const elements=new Map();
const context=vm.createContext({document:{getElementById(id){if(!elements.has(id))elements.set(id,{value:'',innerHTML:'',classList:{toggle(){}}});return elements.get(id);},querySelectorAll(){return [];}},Intl});
vm.runInContext(script.slice(0,script.indexOf("$('checkAll').onclick")),context);
vm.runInContext(`
view='today';$('pullDate').value='2026-10-22';state.sources=[{id:1}];
state.items=[
 {id:1,title:'Ember Orchard Lane',author:'Mira Calder',bucket:'excluded',reason:'Previously passed in BookPilot',review_decision:'pass',reviewed_at:'2026-10-22T18:00:00Z',first_seen:'2026-10-22T17:00:00Z',libraries:[{source_id:1,first_seen:'2026-10-22T17:00:00Z'}],subjects:[],format:'ebook'},
 {id:2,title:'The Winter Station',author:'Orin Vale',bucket:'saved',reason:'Saved to BookPilot To Read',review_decision:'save',first_seen:'2026-10-22T17:00:00Z',libraries:[{source_id:1,first_seen:'2026-10-22T17:00:00Z'}],subjects:[],format:'ebook'},
 {id:3,title:'Older Discovery',author:'Celia Moss',bucket:'review',reason:'Worth a look',first_seen:'2026-10-20T17:00:00Z',libraries:[{source_id:1,first_seen:'2026-10-20T17:00:00Z',checked_at:'2026-10-22T18:00:00Z'}],subjects:[],format:'ebook'},
 {id:4,title:'Second Library Discovery',author:'Rina Alder',bucket:'excluded',reason:'Example tag excluded by your browsing preference',first_seen:'2026-10-22T17:00:00Z',libraries:[{source_id:1,first_seen:'2026-10-20T17:00:00Z'},{source_id:2,first_seen:'2026-10-22T17:00:00Z'}],subjects:[],format:'ebook'}
];renderCards();`,context);
let cards=elements.get('cards').innerHTML;
assert(cards.includes('Ember Orchard Lane'),'Passed books remain in the recovery list');
assert(cards.includes('Undo pass'));
assert(cards.includes('The Winter Station'),'Saved books remain visible');
assert(cards.includes('Second Library Discovery'),'A new discovery at any library is included');
assert(!cards.includes('Older Discovery'),'Refreshing an older item does not change its discovery date');
vm.runInContext("$('pullStatus').value='pass';renderCards();",context);
cards=elements.get('cards').innerHTML;
assert(cards.includes('Ember Orchard Lane'));
assert(!cards.includes('The Winter Station'));
assert.equal(vm.runInContext("state.items[0].review_decision",context),'pass','Replaying never clears decisions');
console.log('Daily replay includes reviewed and filtered discoveries without changing decisions.');
