const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const html=fs.readFileSync('web/templates/arrivals.html','utf8');
const script=html.match(/<script>\s*([\s\S]*?)<\/script>/)[1];
const elements=new Map();let respond;
const context=vm.createContext({document:{getElementById(id){if(!elements.has(id))elements.set(id,{value:'',classList:{toggle(){}},innerHTML:''});return elements.get(id);},querySelectorAll(){return [];}},fetch:()=>new Promise(resolve=>respond=resolve),setTimeout(){},clearTimeout(){}});
vm.runInContext(script.slice(0,script.indexOf("$('checkAll').onclick")),context);
vm.runInContext(`state.items=[{id:1,title:'Ember Orchard Lane',author:'Mira Calder',bucket:'review',libraries:[],subjects:[],format:'ebook'}];renderSources=()=>{};`,context);
(async()=>{
 const refresh=vm.runInContext('load()',context);
 vm.runInContext('pendingLibraryActions++;decisionRevision++;',context);
 respond({ok:true,json:async()=>({sources:[],items:[],counts:{}})});await refresh;
 assert.equal(vm.runInContext('state.items.length',context),1,'A refresh cannot remove cards while a hold is running');
 vm.runInContext(`pendingLibraryActions--;decisionRevision++;actionError('Set your email in your library account.');message('Check complete.');`,context);
 assert.equal(elements.get('actionError').hidden,false,'Job updates do not hide action failures');
 assert.match(elements.get('actionErrorText').textContent,/email/);
 vm.runInContext(`state.sources=[{id:1}];state.items=[
 {id:2,title:'Filtered discovery',author:'Orin Vale',bucket:'excluded',reason:'Fantasy tag excluded by your browsing preference',libraries:[],subjects:[],format:'ebook'},
 {id:3,title:'Reviewed discovery',author:'Celia Moss',bucket:'excluded',reason:'Previously passed in BookPilot',libraries:[],subjects:[],format:'ebook'}
 ];renderCards();`,context);
 assert.match(elements.get('cards').innerHTML,/1 unreviewed books remain/);
 vm.runInContext("view='unreviewed';renderCards();",context);
 assert.match(elements.get('cards').innerHTML,/Filtered discovery/);
 assert.match(elements.get('cards').innerHTML,/data-action="save"/,'Automatically filtered books can still be reviewed');
 assert(!elements.get('cards').innerHTML.includes('Reviewed discovery'));
 console.log('Pending holds preserve cards, errors persist, and filtered unreviewed books remain accessible.');
})().catch(error=>{console.error(error);process.exitCode=1;});
