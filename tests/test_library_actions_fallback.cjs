const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
(async()=>{
 for (const [action,result,shouldSave] of [
  ['hold',{outcome:'failed',message:'The library declined the request (PatronExceededHoldLimit).'},true],
  ['hold',{outcome:'uncertain',message:'(PatronExceededHoldLimit)'},false],
  ['hold',{outcome:'failed',message:'Sign in again.'},false],
  ['borrow',{outcome:'failed',message:'(PatronExceededHoldLimit)'},false],
  ['hold',{outcome:'saved',message:'Saved for later.'},false]
 ]) {
  const calls=[];
  let listener;
  const window={addEventListener(type,fn){listener=fn;},postMessage(data){queueMicrotask(()=>listener({source:window,origin:'http://localhost:5000',data:{channel:'bookpilot-library-response',id:data.id,result:data.type==='bookpilot-ping'?{ready:true}:result}}));}};
  const ctx=vm.createContext({window,location:{origin:'http://localhost:5000'},crypto:require('node:crypto').webcrypto,setTimeout,clearTimeout,
   async fetch(url,options){calls.push({url,options});return {ok:true,json:async()=>({token:'ticket'})};}});
  vm.runInContext(fs.readFileSync('web/static/library-actions.js','utf8'),ctx);
  const actual=await window.BookPilotLibraryActions.run(7,action);
  assert.equal(actual.outcome,shouldSave?'saved':result.outcome);
  assert.equal(calls.length,shouldSave?2:1);
  if(shouldSave){assert.equal(calls[1].url,'/api/arrivals/items/7/decision');assert.deepEqual(JSON.parse(calls[1].options.body),{action:'save'});}
 }
 console.log('Installed signed extension hold-limit fallback passed.');
})().catch(error=>{console.error(error);process.exitCode=1;});
