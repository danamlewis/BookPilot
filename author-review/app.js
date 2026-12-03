const $ = id => document.getElementById(id);
const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let review=null, busy=false, activeId=null;
function message(text,error=false){$('status').textContent=text;$('status').classList.toggle('error',error);}
async function api(url,options={}){const response=await fetch(url,options),data=await response.json();if(!response.ok)throw new Error(data.error||'The request could not be completed.');return data;}
function visibleBooks(){
  const query=$('search').value.trim().toLocaleLowerCase(),mode=$('view').value;
  return review.books.filter(b=>{
    const group=review.groups?.find(g=>g.id===b.group_id);
    return (!query||`${b.title} ${b.display_title||''} ${b.story} ${group?.title||''} ${group?.story||''}`.toLocaleLowerCase().includes(query))&&
      (mode==='all'||mode==='pending'&&!b.decision&&b.actionable||b.decision===mode);
  });
}
function link(title,url){return typeof url==='string'&&url.startsWith('https://')?`<a href="${escape(url)}" target="_blank" rel="noopener noreferrer">${escape(title)}</a>`:escape(title);}
function bookRow(b,grouped=false){
  const name=b.display_title||b.title;
  const buttons=[['save','Save','Saved ✓'],['pass','Pass','Passed ✓'],['read','Already read','Read ✓']].map(([action,label,done])=>`<button class="${action}" data-action="${action}" aria-label="${label} ${escape(name)}" ${busy||!b.actionable||b.decision===action?'disabled':''}>${b.decision===action?done:label}</button>`).join('');
  const label={save:'Saved to To Read',pass:'Passed in BookPilot',read:'Already read in BookPilot'}[b.decision];
  return `<tr tabindex="0" data-id="${b.catalog_id}" class="${activeId===b.catalog_id?'active':''}"><td class="rank">${grouped?escape(b.position||'—'):b.rank}</td><td class="book">${link(name,b.source)}<span class="source-hint">${escape(b.source_label || (b.source ? 'Story source ↗' : 'No synopsis source'))}</span></td><td class="story">${escape(b.story)}</td><td class="actions"><div class="buttons">${buttons}</div>${label?`<span class="decision">${label}</span>`:''}${b.notice&&b.decision!=='read'?`<span class="notice">${escape(b.notice)}</span>`:''}${b.research_note?`<span class="notice">${escape(b.research_note)}</span>`:''}</td></tr>`;
}
function render(){
  if(!review)return;
  const books=visibleBooks(),count=action=>review.books.filter(b=>b.decision===action).length,pending=review.books.filter(b=>!b.decision&&b.actionable).length;
  $('stats').innerHTML=`${review.groups?`<span><strong>${review.groups.length}</strong> ranked series / stories</span>`:''}<span><strong>${review.books.length}</strong> books</span><span><strong>${pending}</strong> to review</span><span><strong>${count('save')}</strong> saved</span><span><strong>${count('pass')}</strong> passed</span><span><strong>${count('read')}</strong> read</span>`;
  $('flat').hidden=!!review.groups;$('groups').hidden=!review.groups;
  if(review.groups){
    $('rows').innerHTML='';
    $('groups').innerHTML=review.groups.map(g=>{
      const children=books.filter(b=>b.group_id===g.id);if(!children.length)return '';
      return `<section class="series sheet" aria-label="${escape(g.title)}"><div class="series-overview"><h2><span class="group-rank">${g.rank}</span>${escape(g.title)}</h2><p>${escape(g.story)}</p>${g.note?`<p class="group-note">${escape(g.note)}</p>`:''}</div><table><caption class="sr-only">${escape(g.title)} books in reading order</caption><thead><tr><th scope="col">Book</th><th scope="col">Title</th><th scope="col">The story</th><th scope="col">Your decision</th></tr></thead><tbody>${children.map(b=>bookRow(b,true)).join('')}</tbody></table></section>`;
    }).join('');
  }else{$('groups').innerHTML='';$('rows').innerHTML=books.map(b=>bookRow(b)).join('');}
  $('empty').hidden=books.length>0;$('empty').textContent=$('search').value?'No books match that search.':$('view').value==='pending'?'You’re all caught up. Your decisions are saved in BookPilot.':'No books in this view yet.';
  $('refresh').disabled=busy;$('author').disabled=busy;
}
function focusRow(id){activeId=id;document.querySelectorAll('tr[data-id]').forEach(r=>r.classList.toggle('active',Number(r.dataset.id)===id));document.querySelector(`tr[data-id="${id}"]`)?.focus({preventScroll:true});}
async function decide(id,action){
  if(busy)return;const book=review.books.find(b=>b.catalog_id===id);if(!book?.actionable||book.decision===action)return;
  const current=visibleBooks(),index=current.findIndex(b=>b.catalog_id===id),next=current[index+1]?.catalog_id??current[index-1]?.catalog_id;
  busy=true;render();message(`Saving your decision for “${book.display_title||book.title}”…`);
  try{
    const result=await api('/api/decision',{method:'POST',headers:{'Content-Type':'application/json','X-Review-Token':review.token},body:JSON.stringify({catalog_id:id,action,review_id:review.review_id})});
    book.decision=result.decision;if(action==='read')book.actionable=false;
    message(`${action==='save'?'Saved':action==='read'?'Marked already read':'Passed'} “${book.display_title||book.title}” in BookPilot.`);activeId=$('view').value==='pending'?next:id;
  }catch(error){message(error.message,true);activeId=id;}finally{busy=false;render();if(activeId!=null)focusRow(activeId);}
}
async function load(id){
  if(busy)return;busy=true;render();
  try{
    const selected=typeof id==='string'?id:new URLSearchParams(location.search).get('review')||review?.review_id;
    const fresh=await api('/api/review'+(selected?'?review='+encodeURIComponent(selected):''));review=fresh;
    $('author').innerHTML=review.reviews.map(r=>`<option value="${escape(r.id)}">${escape(r.author)}</option>`).join('');$('author').value=review.review_id;
    $('title').textContent=review.author;document.title=`${review.author} · Author review`;
    history.replaceState(null,'','/?review='+encodeURIComponent(review.review_id));
    $('review-note').textContent=review.review_note||'';$('review-note').hidden=!review.review_note;
    message('Ready. Save, pass, or mark a book already read to record your decision in BookPilot.');
  }catch(error){if(review)$('author').value=review.review_id;message(error.message,true);}finally{busy=false;render();}
}
$('content').addEventListener('click',event=>{const row=event.target.closest('tr[data-id]');if(!row)return;activeId=Number(row.dataset.id);const button=event.target.closest('button[data-action]');if(button)decide(activeId,button.dataset.action);else if(!event.target.closest('a'))focusRow(activeId);});
$('content').addEventListener('focusin',event=>{const row=event.target.closest('tr[data-id]');if(!row)return;activeId=Number(row.dataset.id);document.querySelectorAll('tr[data-id]').forEach(r=>r.classList.toggle('active',r===row));});
$('content').addEventListener('keydown',event=>{
  if(event.target.closest('button,a')||busy||event.metaKey||event.ctrlKey||event.altKey)return;const row=event.target.closest('tr[data-id]');if(!row)return;
  const id=Number(row.dataset.id),key=event.key.toLowerCase();if(['s','p','r'].includes(key)){event.preventDefault();decide(id,{s:'save',p:'pass',r:'read'}[key]);}
  if(key==='arrowdown'||key==='arrowup'){event.preventDefault();const rows=[...document.querySelectorAll('tr[data-id]')],i=rows.indexOf(row),next=rows[i+(key==='arrowdown'?1:-1)];if(next){focusRow(Number(next.dataset.id));next.scrollIntoView({block:'nearest'});}}
});
$('search').addEventListener('input',render);$('view').addEventListener('change',render);$('refresh').addEventListener('click',()=>load());$('author').addEventListener('change',()=>{activeId=null;$('search').value='';load($('author').value);});
load();
