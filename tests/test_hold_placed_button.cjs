const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const context = vm.createContext({window:{addEventListener(){}}, location:{origin:'http://localhost:5000'}});
vm.runInContext(fs.readFileSync('web/static/library-actions.js','utf8'),context);
const classes = new Set(['action-btn','library-primary']);
const attributes = new Map([['aria-busy','true']]);
const button = {
 textContent:'Placing hold…', disabled:false,
 classList:{remove(...names){names.forEach(n=>classes.delete(n));},add(n){classes.add(n);}},
 removeAttribute(n){attributes.delete(n);},setAttribute(n,v){attributes.set(n,v);}
};
context.window.BookPilotLibraryActions.markHoldPlaced(button);
assert.equal(button.textContent,'Hold placed');
assert.equal(button.disabled,true);
assert(classes.has('library-action-complete'));
assert(!classes.has('library-primary'));
assert(!attributes.has('aria-busy'));
const script=fs.readFileSync('web/templates/arrivals.html','utf8').match(/<script>\s*([\s\S]*?)<\/script>/)[1];
vm.runInContext(script.slice(script.indexOf('function arrivalLibraryRow('),script.indexOf('function selectArrivalView(')),context);
vm.runInContext("var escapeHtml=String; var date=()=>''; var libraryFeedback=new Map(); var availabilityLabel=()=>'';",context);
const row=vm.runInContext("arrivalLibraryRow({id:1,title:'Example',library_activity:{action:'hold',status:'confirmed',source_id:2,label:'On hold'}},{source_id:2,item_id:3,library:'Test',url:'https://example.overdrive.com'})",context);
assert(row.includes('disabled>Hold placed</button>'));
assert(!row.includes('Place a hold</button>'));
console.log('Confirmed hold renders a disabled completed button.');
