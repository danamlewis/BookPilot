const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const html = fs.readFileSync(require('node:path').join(__dirname,'../web/templates/arrivals.html'),'utf8');
const script = html.match(/<script>\s*([\s\S]*?)<\/script>/)[1];
const requests = [], timers = new Map(), elements = new Map();
let timerId=0;
const context = vm.createContext({
 document:{getElementById(id){if(!elements.has(id))elements.set(id,{value:'',classList:{toggle(){}},innerHTML:''});return elements.get(id);},querySelectorAll(){return [];}},
 setTimeout(fn){timers.set(++timerId,fn);return timerId;},clearTimeout(id){timers.delete(id);},
 fetch(url,options){return new Promise(resolve=>requests.push({url,options,resolve}));}
});
vm.runInContext(script.slice(0,script.indexOf("$('checkAll').onclick")),context);
vm.runInContext(`state.items=[1,2,3].map(id=>({id,title:'Discovery '+id,author:'Mira Calder',bucket:'review',libraries:[],subjects:[],format:'ebook'}));`,context);
function reply(index,data={},ok=true){requests[index].resolve({ok,json:async()=>data});}
function bucket(id){return vm.runInContext(`state.items.find(i=>i.id===${id}).bucket`,context);}
(async()=>{
 const stale=vm.runInContext('load()',context);
 const first=vm.runInContext("reviewArrival(1,'pass')",context);
 const second=vm.runInContext("reviewArrival(2,'save')",context);
 assert.equal(bucket(1),'excluded','Pass removes the book before the server responds');
 assert.equal(bucket(2),'saved','Save moves the book before the server responds');
 assert(!elements.get('cards').innerHTML.includes('Discovery 1'),'Passed card immediately leaves the visible list');
 await vm.runInContext("reviewArrival(1,'pass')",context);
 assert.equal(requests.length,3,'Duplicate clicks on a pending book are ignored');
 reply(2);await second;
 assert.equal(bucket(2),'saved','Save updates without waiting for Pass or a ranking reload');
 reply(1);await first;
 assert.equal(bucket(1),'excluded');
 assert.equal(requests.length,3,'Decisions do not each trigger a full reload');
 reply(0,{items:[]});await stale;
 assert.equal(bucket(1),'excluded','An older response cannot overwrite decisions');
 assert.equal(timers.size,1,'Rapid clicks share one deferred refresh');
 const fail=vm.runInContext("reviewArrival(3,'pass')",context);
 assert.equal(bucket(3),'excluded','Pending Pass is visible immediately');
 reply(3,{error:'Please retry'},false);await fail;
 assert.equal(bucket(3),'review','A failed save keeps the book available');
 assert.equal(vm.runInContext('pendingDecisions.size',context),0);
 assert(elements.get('cards').innerHTML.includes('Discovery 3'),'A failed Pass restores its card');
 assert.equal(bucket(1),'excluded','Failure does not undo another successful Pass');
 assert.equal(bucket(2),'saved','Failure does not undo another successful Save');
 console.log('Rapid arrival decisions and stale refresh protection passed.');
})().catch(error=>{console.error(error);process.exitCode=1;});
