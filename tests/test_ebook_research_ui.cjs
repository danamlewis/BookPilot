const assert=require('node:assert/strict');const fs=require('node:fs');const vm=require('node:vm');
const html=fs.readFileSync('web/templates/index.html','utf8');
const first=html.indexOf('function recommendationIdentityKey('),last=html.indexOf('// Handle duplicate',first);
const data={recommendations:[{title:'Harbor Promise',author:'Writer',research:{work_key:['harbor promise','writer']}},{title:'Harbor Promise (Book #2)',author:'Writer',research:{work_key:['harbor promise','writer']}},{title:'Collection',author:'Writer',research:{work_key:['collection','writer']}}],total:3};
const group={authorRecommendations:[...data.recommendations]};
const container={recommendationData:data,dataset:{},querySelector:()=>null,querySelectorAll:()=>[group]};
const ctx={window:{bookpilotResearchEnabled:true},document:{getElementById:()=>({querySelector:()=>container}),querySelector:()=>null}};
vm.createContext(ctx);vm.runInContext(html.slice(first,last),ctx);
ctx.suppressRecommendationInClientState('ebook','Harbor Promise','Writer');
assert.equal(data.total,1);assert.equal(data.recommendations[0].title,'Collection');assert.equal(group.authorRecommendations.length,1);assert.equal(container.suppressedRecommendationKeys.size,2);
console.log('Known edition aliases disappear together; collections stay separate.');
const research=fs.readFileSync('web/static/ebook-research.js','utf8');
const applyStart=research.indexOf('function applyBookResearch(');
const applyEnd=research.indexOf('function installAuthorResearch(',applyStart);
const applyScope={};vm.createContext(applyScope);vm.runInContext(research.slice(applyStart,applyEnd),applyScope);
const bookWithSupport={read_support:{supported:false,reason:''}};
applyScope.applyBookResearch(bookWithSupport,{recommendation:{supported:true,reason:'Similar content to a saved book'}});
assert.equal(bookWithSupport.read_support.supported,true);
applyScope.applyBookResearch(bookWithSupport,{recommendation:{supported:false,reason:'Insufficient evidence'}});
assert.equal(bookWithSupport.read_support.supported,false,'Research refresh must clear stale research support');
const catalogSupport={supported:true,reason:'Same catalog series'};
const catalogBook={read_support:catalogSupport};
applyScope.applyBookResearch(catalogBook,{recommendation:{supported:true,reason:'Similar synopsis'}});
applyScope.applyBookResearch(catalogBook,undefined);
assert.equal(catalogBook.read_support,catalogSupport,'Catalog evidence survives research refresh');
const anchorStart=research.indexOf('if (!authorContainer.isConnected');
const anchorEnd=research.indexOf('\n            });',anchorStart);
function anchorCheck(headerTop, currentTop, toolbarBottom, connected=true) {
  let scrolled=null;
  const scope={authorContainer:{isConnected:connected,hidden:false,closest:()=>({querySelector:()=>({getBoundingClientRect:()=>({bottom:toolbarBottom})})})},header:{getBoundingClientRect:()=>({top:currentTop})},headerTop,window:{scrollBy:args=>scrolled=args}};
  vm.createContext(scope);vm.runInContext(`(function(){${research.slice(anchorStart,anchorEnd)}})()`,scope);return scrolled;
}
assert.equal(anchorCheck(400,250,200).top,-150);
assert.equal(anchorCheck(-100,20,200).top,-192);
assert.equal(anchorCheck(400,250,200,false),null);
assert(research.includes("button.className = 'research-author-btn'"));
console.log('Author position restored below sticky toolbar; detached groups do not steal scroll.');

// Reproduce a long synopsis update shifting the visible book and closing its details.
const preservation=research.slice(0,research.indexOf('/* In-place ebook research'));
let top=-100,correction=0;
const card={dataset:{author:'Writer',title:'Harbor Promise'},hidden:false,
  getBoundingClientRect:()=>({top,bottom:top+600,height:600})};
const detail={dataset:{},open:true,closest:()=>card,querySelector:()=>({textContent:'Synopsis'})};
let currentCards=[card];
const root={querySelectorAll:selector=>selector==='details'?[detail]:currentCards};
const preservationScope={window:{scrollBy:args=>correction=args.top},Date};
vm.createContext(preservationScope);vm.runInContext(preservation,preservationScope);
const saved=preservationScope.window.captureEbookReview(root);
top=350;detail.open=false;
preservationScope.window.restoreEbookReview(root,saved,'test-update');
assert.equal(detail.open,true,'refresh must restore the open synopsis');
assert.equal(correction,450,'refresh must preserve the visible book offset, not scroll to its author');
assert.equal(preservationScope.window.bookpilotReviewDiagnostics[0].reason,'test-update');
const saveStart=html.indexOf('function handleThumbsUp('),saveEnd=html.indexOf('// Handle thumbs down',saveStart);
const saveHandler=html.slice(saveStart,saveEnd);
assert(!saveHandler.includes('loadEbookRecs('),'Save must update the ebook queue in place without rebuilding it');
console.log('Long synopsis update retains disclosure and book offset; Save no longer reloads the queue.');
