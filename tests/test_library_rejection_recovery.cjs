const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
(async()=>{
 for(const [message,corrected] of [
  ['The library declined the request (NotificationEmailRequired). Check your card, holds/loan limits, and account. The request may have succeeded; it is saved in Library activity for review.',true],
  ['The library declined the request. Check your card, holds/loan limits, and account. The request may have succeeded.',true],
  ['The request was sent, but its hold status could not be confirmed.',false],
  ['The library request finished, but BookPilot could not record its result.',false]
 ]){
  const calls=[];let listener;
  const window={addEventListener(type,fn){listener=fn;},postMessage(data){queueMicrotask(()=>listener({source:window,origin:'http://localhost:5000',data:{channel:'bookpilot-library-response',id:data.id,result:data.type==='bookpilot-ping'?{ready:true}:{outcome:'uncertain',message}}}));}};
  const ctx=vm.createContext({window,location:{origin:'http://localhost:5000'},crypto:require('node:crypto').webcrypto,setTimeout,clearTimeout,
   async fetch(url,options){calls.push({url,options});return {ok:true,json:async()=>({token:'ticket'})};}});
  vm.runInContext(fs.readFileSync('web/static/library-actions.js','utf8'),ctx);
  const actual=await window.BookPilotLibraryActions.run(7,'hold');
  assert.equal(actual.outcome,corrected?'failed':'uncertain');
  assert.equal(calls.length,corrected?2:1);
  if(corrected){assert.equal(calls[1].url,'/api/library-actions/ticket/complete');assert.equal(JSON.parse(calls[1].options.body).explicit_rejection,true);assert(!actual.message.includes('may have succeeded'));}
 }
 console.log('Explicit rejections return to discoveries; genuinely uncertain transactions remain tracked.');
})().catch(error=>{console.error(error);process.exitCode=1;});
