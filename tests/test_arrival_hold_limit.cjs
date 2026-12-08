const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const html = fs.readFileSync('web/templates/arrivals.html','utf8');
const handler = html.split("$('cards').addEventListener('submit', async event=>{")[1].split("\n});")[0];
(async()=>{
 for (const outcome of ['saved','failed','uncertain']) {
  const messages=[], errors=[], reloads=[];
  const button={value:'hold',textContent:'Place a hold'};
  const note={classList:{toggle(name,value){errors.push(value);}}};
  const card={querySelectorAll:()=>[button],querySelector:()=>null};
  const form={closest:selector=>selector==='.card'?card:{nextElementSibling:note,querySelector:()=>null},getAttribute:()=>'/api/arrivals/items/7'};
  const context=vm.createContext({
   pendingLibraryActions:0,decisionRevision:0,libraryFeedback:new Map(),document:{},$:()=>({}),actionError:text=>messages.push([text,true]),
   event:{target:{closest:()=>form},submitter:button,preventDefault(){}},
   BookPilotLibraryActions:{feedback(result){return {text:result.message,error:result.outcome!=='saved'};},async run(id,action){assert.equal(id,7);assert.equal(action,'hold');return {outcome,message:'Library result'};}},
   message:(text,error=false)=>{if(text)messages.push([text,error]);},async load(options){reloads.push(options);}
  });
  await vm.runInContext(`(async()=>{${handler}})()`,context);
  assert.equal(reloads.length,1);
  assert.equal(messages[0][1],outcome!=='saved');
  assert.equal(errors.at(-1),outcome!=='saved');
  assert.equal(button.disabled,false);
  assert.equal(context.pendingLibraryActions,0);
  assert.equal(context.decisionRevision,2);
 }
 console.log('Hold-limit save refreshes arrival cards without displaying an error; other failures retain their handling.');
})().catch(error=>{console.error(error);process.exitCode=1;});
