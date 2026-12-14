const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const origin = 'http://127.0.0.1:5000';
const host = 'examplelibrary.overdrive.com';
const library = 'https://' + host;
const token = 't'.repeat(43);
const saved = 'reader+holds@example.com';
const existing = 'library@example.com';
const noEmail = {errorCode:'NotificationEmailRequired'};
const placed = {success:true};
const verified = {holdListPosition:3};
const signedIn = 'window.OverDrive.isAuthenticated = true; window.OverDrive.hasLinkedCards = true;';
const ticket = {action:'hold', url:library+'/media/1', media_id:'1', library:'Example Library', title:'Example Book'};

async function simulate(queue, {approve=true, local=saved, action='hold'}={}) {
  let background, content, request, reply, completed, prompt;
  const calls = [];
  const extension = {id:'test@bookpilot.local'};
  const sender = {url:origin+'/#books-to-read',frameId:0,tab:{id:123}};
  const browser = {
    permissions:{contains:async()=>true},
    runtime:{...extension,onMessage:{addListener(fn){background=fn;}}},
    tabs:{sendMessage:async (id,payload,options)=>{
      assert.equal(id,123);
      assert.equal(options.frameId,0);
      assert(!JSON.stringify(payload).includes(saved));
      return content(payload,extension);
    }}
  };
  const fetch = async (url,options)=>{
    calls.push({url,options});
    if (url===origin+'/api/library-actions/'+token+'/claim') return {ok:true,json:async()=>({...ticket,action})};
    if (url===origin+'/api/library-actions/'+token+'/complete') {
      completed=JSON.parse(options.body);
      return {ok:true,json:async()=>({})};
    }
    if (url===origin+'/api/settings/hold-email') {
      assert.equal(options.cache,'no-store');
      assert.equal(options.redirect,'error');
      return {ok:true,json:async()=>({email:local})};
    }
    assert(url.startsWith(library+'/'));
    assert.equal(options.credentials,'include');
    assert(queue.length, 'Unexpected request '+url);
    const next=queue.shift();
    if (next instanceof Error) throw next;
    return {url,ok:true,status:200,text:async()=>typeof next==='string'?next:JSON.stringify(next)};
  };
  class DOMParser {
    parseFromString(){return {querySelector:()=>({value:'csrf'}),documentElement:{lang:'en'}};}
  }
  const ctx=vm.createContext({browser, fetch, URL, URLSearchParams, AbortSignal, DOMParser, setTimeout, clearTimeout});
  for(const file of ['overdrive','background']) vm.runInContext(fs.readFileSync('browser-extension/'+file+'.js','utf8'),ctx);
  const window={
    addEventListener(type,fn){request=fn;},
    confirm(text){assert(!prompt);prompt=text;return approve;},
    postMessage(data,target){assert.equal(target,origin);reply=data.result;}
  };
  const runtime={...extension,onMessage:{addListener(fn){content=fn;}},sendMessage:data=>background(data,sender)};
  vm.runInNewContext(fs.readFileSync('browser-extension/content.js','utf8'),{
    browser:{runtime}, window, location:new URL(origin)
  });
  await request({source:window,origin,data:{channel:'bookpilot-library-request',type:'bookpilot-action',id:'a',token}});
  assert.equal(queue.length,0);
  assert.equal(completed.outcome,reply.outcome);
  const remote = calls.filter(c=>c.url.startsWith(library));
  const writes = remote.filter(c=>c.options.method);
  for (const call of writes) {
    assert.equal(call.options.redirect,'error');
    assert.equal(call.options.headers['csrf-token'],'csrf');
  }
  for (const address of [saved,existing]) {
    assert(!JSON.stringify({reply,prompt,completed,localCalls:calls.filter(c=>!remote.includes(c))}).includes(address));
  }
  return {prompt,reply,writes,reads:calls.filter(c=>c.url.endsWith('/settings/hold-email')).length};
}

(async()=>{
  let r=await simulate([signedIn,existing,placed,verified]);
  assert.equal(r.reads,0);assert(!r.prompt);
  assert.equal(JSON.parse(r.writes[0].options.body).email,existing);

  r=await simulate([signedIn,'',placed,verified,saved]);
  assert.match(r.prompt,/examplelibrary\.overdrive\.com/);
  assert.match(r.prompt,/Example Book/);
  assert.equal(r.reply.outcome,'success');assert.match(r.reply.message,/library saved/);
  assert.equal(r.writes.length,1);
  assert.equal(JSON.parse(r.writes[0].options.body).email,saved);

  r=await simulate([signedIn,'""',placed,verified,'',{},saved]);
  assert.deepEqual(r.writes.map(c=>[c.url,c.options.method]),[
    [library+'/media/hold','POST'],[library+'/media/holds/edit/1','PUT']
  ]);
  assert.equal(new URLSearchParams(r.writes[1].options.body).get('email'),saved);
  assert.match(r.reply.message,/library saved/);

  for (const queue of [[signedIn,'',placed,verified,new Error('offline')],
                       [signedIn,null,placed,verified,'',new Error('offline')],
                       [signedIn,'',placed,verified,existing]]) {
    r=await simulate(queue);
    assert.equal(r.reply.outcome,'success');assert.match(r.reply.message,/could not be verified/);
    assert.equal(r.writes.filter(c=>c.options.method==='POST').length,1);
  }
  r=await simulate([signedIn,''],{approve:false});
  assert(r.prompt);assert.equal(r.reply.outcome,'failed');assert.equal(r.writes.length,0);
  for (const local of ['',null,'invalid','two@example.com\nother@example.com']) {
    r=await simulate([signedIn,''],{local});
    assert(!r.prompt);assert.equal(r.writes.length,0);assert.match(r.reply.message,/Settings/);
  }
  r=await simulate([signedIn,existing,noEmail,placed,verified,saved]);
  assert(r.prompt);assert.deepEqual(r.writes.map(c=>JSON.parse(c.options.body).email),[existing,saved]);
  r=await simulate([signedIn,saved,noEmail]);
  assert(!r.prompt);assert.equal(r.writes.length,1);assert.equal(r.reply.outcome,'failed');
  r=await simulate([signedIn,noEmail,noEmail]);
  assert.equal(r.writes.length,1);assert.equal(r.reply.outcome,'failed');
  for (const queue of [[signedIn,existing,new Error('offline')],[signedIn,'',placed,noEmail],[signedIn,'',new Error('offline')]]) {
    r=await simulate(queue);assert.equal(r.reply.outcome,'uncertain');assert.equal(r.writes.length,1);
  }
  r=await simulate([signedIn,'<html>Sign in</html>']);
  assert.equal(r.reads,0);assert.equal(r.writes.length,0);
  r=await simulate([signedIn,[{lendingPeriod:7,units:'days'}],{expires:'2030-01-01'}],{action:'borrow'});
  assert.equal(r.reads,0);assert(!r.prompt);assert.equal(r.reply.outcome,'success');
  console.log('Hold email consent, fallback, verification, privacy and duplicate prevention passed.');
})().catch(error=>{console.error(error);process.exitCode=1;});
