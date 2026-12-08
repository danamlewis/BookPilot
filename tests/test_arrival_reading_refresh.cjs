const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const html = fs.readFileSync(path.join(__dirname,'../web/templates/arrivals.html'),'utf8');
const script = html.match(/<script>\s*([\s\S]*?)<\/script>/)[1];
let reading = true, renders = 0, refreshes = 0;
const context = vm.createContext({
 document:{querySelectorAll(selector){return selector === '#cards details.description-details[open]' && reading ? [{}] : [];}},
 fetch:async()=>({ok:true,json:async()=>({items:[],sources:[],counts:{}})})
});
vm.runInContext(script.slice(0,script.indexOf("$('checkAll').onclick")),context);
context.renderCards=()=>{renders++;};
context.renderSources=()=>{refreshes++;};
(async()=>{
 await vm.runInContext('load()',context);
 await vm.runInContext('load()',context);
 assert.equal(renders,0,'Repeated idle refreshes never replace cards while reading');
 assert.equal(refreshes,2,'Background data still refreshes');
 await vm.runInContext('load({renderWhileReading:true})',context);
 assert.equal(renders,1,'An explicit action can update the displayed cards');
 reading=false;
 await vm.runInContext('load()',context);
 assert.equal(renders,2,'Refreshes render normally once descriptions are closed');
 console.log('Background refreshes preserve the reading DOM.');
})().catch(error=>{console.error(error);process.exitCode=1;});
