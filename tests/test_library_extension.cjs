const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
global.DOMParser = class {parseFromString(html) {return {querySelector:()=>html.includes('csrf')?{value:'session-token'}:null,documentElement:{lang:'en'}};}};
vm.runInThisContext(fs.readFileSync('browser-extension/overdrive.js','utf8'));
const ticket={url:'https://examplelibrary.overdrive.com/media/1',media_id:'1',action:'hold',library:'Example Library'};
const logged='<input id="csrf"><script>window.OverDrive.isAuthenticated = true; window.OverDrive.hasLinkedCards = true;</script>';
function mock(queue, calls=[]) {return async (url, options)=>{calls.push({url,options});assert.equal(options.credentials,'include');const next=queue.shift();if(next instanceof Error)throw next;assert.ok(next, 'Unexpected network request');return {url,ok:next.status?next.status<400:true,status:next.status||200,text:async()=>typeof next.body==='string'?next.body:JSON.stringify(next.body)};};}
(async()=>{
 let calls=[];
 let result=await BookPilotOverDrive.perform(ticket,mock([{body:'window.OverDrive.isAuthenticated = false;'}],calls));
 assert.equal(result.outcome,'failed');assert.match(result.message,/not signed in/);assert.equal(calls.length,1);
 calls=[];
 result=await BookPilotOverDrive.perform(ticket,mock([{body:logged},{body:'reader@example.com'},{body:{success:true}},{body:{holdListPosition:5}}],calls));
 assert.equal(result.outcome,'success');assert.equal(calls.filter(c=>c.options.method==='POST').length,1);
 assert.equal(calls[2].options.headers['csrf-token'],'session-token');assert.equal(JSON.parse(calls[2].options.body).mediaId,'1');assert.ok(!JSON.stringify(result).includes('reader@example.com'));
 result=await BookPilotOverDrive.perform(ticket,mock([{body:logged},{body:'reader@example.com'},{status:400,body:{errorCode:'PatronExceededHoldLimit'}}]));
 assert.equal(result.outcome,'failed');assert.match(result.message,/PatronExceededHoldLimit/);assert.equal(result.reason,'PatronExceededHoldLimit');
 result=await BookPilotOverDrive.perform(ticket,mock([{body:logged},{body:'reader@example.com'},{status:401,body:{}}]));
 assert.equal(result.outcome,'failed');assert.match(result.message,/not signed in/);
 result=await BookPilotOverDrive.perform(ticket,mock([{body:logged},{body:'reader@example.com'},new Error('Network disconnected')]));
 assert.equal(result.outcome,'uncertain');assert.match(result.message,/may have succeeded/);
 result=await BookPilotOverDrive.perform(ticket,mock([{body:logged},{body:'reader@example.com'},{body:{success:true}},{body:{}}]));
 assert.equal(result.outcome,'uncertain');
 calls=[];
 result=await BookPilotOverDrive.perform(ticket,mock([{body:logged},{body:''}],calls));
 assert.equal(result.outcome,'failed');assert.equal(calls.length,2);
 calls=[];
 result=await BookPilotOverDrive.perform({...ticket,action:'borrow'},mock([{body:logged},{body:[{lendingPeriod:21,units:'days',isPreferredLendingPeriod:true}]},{body:{expires:'2026-11-02T00:00:00Z'}}],calls));
 assert.equal(result.outcome,'success');assert.match(calls[2].options.body,/lendingPeriod=21/);
 assert.throws(()=>BookPilotOverDrive.destination({...ticket,url:'https://evil.com/media/1'}));
 assert.throws(()=>BookPilotOverDrive.destination({...ticket,url:'https://examplelibrary.overdrive.com/media/2'}));
 const host = 'examplelibrary.overdrive.com';
 const account = (data, requests) => BookPilotOverDrive.holdCapacity(host,
   mock([{body:logged}, {body:{data, email:'reader@example.com'}}], requests));
 calls=[];
 assert.deepEqual(await account({holdsCount:6,holdsLimit:10,loansCount:9},calls), {status:'ok',used:6,limit:10});
 assert.deepEqual(calls.map(c=>c.url), ['https://'+host+'/account/holds','https://'+host+'/rest/account/limits']);
 assert(calls.every(c=>(c.options.method||'GET')==='GET' && c.options.cache==='no-store' && c.options.redirect==='manual'));
 assert.equal(calls[1].options.headers['csrf-token'],'session-token');
 for (const n of [0,10,11]) {
   assert.deepEqual(await account({holdsCount:n,holdsLimit:10}), {status:'ok',used:n,limit:10});
 }
 for (const data of [{holdsCount:2},{holdsLimit:10},{holdsCount:-1,holdsLimit:10},{holdsCount:1,holdsLimit:null},{holdsCount:'0',holdsLimit:5}]) {
   assert.deepEqual(await account(data), {status:'unavailable'});
 }
 assert.deepEqual(await BookPilotOverDrive.holdCapacity(host,mock([{body:'window.OverDrive.isAuthenticated = false;'}])),{status:'signin'});
 assert.deepEqual(await BookPilotOverDrive.holdCapacity(host,mock([{body:logged.replace('hasLinkedCards = true','hasLinkedCards = false')}])),{status:'card'});
 assert.deepEqual(await BookPilotOverDrive.holdCapacity(host,mock([{body:logged},{status:401}])),{status:'signin'});
 assert.deepEqual(await BookPilotOverDrive.holdCapacity(host,mock([{body:logged},new Error('private details')])),{status:'unavailable'});
 let handler;
 calls=[];
 const context = vm.createContext({
   URL, AbortSignal, DOMParser, fetch:mock([{body:logged},{body:{data:{holdsCount:4,holdsLimit:8}}}],calls),
   browser:{runtime:{getManifest:()=>({version:'0.1.4'}),onMessage:{addListener(fn){handler=fn;}}},
     permissions:{contains:async ({origins})=>origins[0]==='https://'+host+'/*'}}
 });
 for (const file of ['overdrive','background']) vm.runInContext(fs.readFileSync('browser-extension/'+file+'.js','utf8'),context);
 const sender={url:'http://localhost:5000/#books-to-read',frameId:0};
 const query={type:'bookpilot-hold-capacity',host};
 assert.equal((await handler({type:'bookpilot-ping'},sender)).holdCapacity,true);
 for (const invalid of [{...sender,frameId:1},{...sender,url:'http://localhost:8000/'}]) {
   assert.equal((await handler(query,invalid)).outcome,'failed');
 }
 for (const invalid of ['other.example.com','examplelibrary.overdrive.com/path','evil.com/?a=.overdrive.com']) {
   assert.equal((await handler({...query,host:invalid},sender)).status,'unavailable');
 }
 assert.equal((await handler({...query,host:'other.overdrive.com'},sender)).status,'connect');
 assert.equal(calls.length,0);
 assert.deepEqual({...await handler(query,sender)},{status:'ok',used:4,limit:8});
 assert.equal(calls.length,2);
 console.log('Read-only hold capacity, permission checks, privacy, and missing account data passed.');
 // The shipped extension has no tabs permission or tab-opening calls.
 const manifest=JSON.parse(fs.readFileSync('browser-extension/manifest.json','utf8'));
 assert.ok(!manifest.permissions.includes('tabs'));
 for (const file of ['background.js','content.js','overdrive.js']) assert.ok(!fs.readFileSync('browser-extension/'+file,'utf8').includes('tabs.create'));
 console.log('Library extension: login, confirmed hold, limits, uncertain responses, borrowing, and URL validation passed.');
})().catch(error=>{console.error(error);process.exitCode=1;});
