// Preserve the visible book and nested disclosure choices across necessary DOM updates.
function reviewElementKey(element) {
    const card = element.closest('.recommendation-item');
    return JSON.stringify([card?.dataset.author, card?.dataset.title,
        element.dataset.collapseKey || '', element.querySelector('summary')?.textContent || '']);
}
window.captureEbookReview = function(root) {
    const cards = [...root.querySelectorAll('.recommendation-item')];
    const anchors = cards.filter(card => {
        const box = card.getBoundingClientRect();
        return !card.hidden && box.height > 0 && box.bottom > 160;
    }).slice(0, 3).map(card => ({author:card.dataset.author, title:card.dataset.title,
        top:card.getBoundingClientRect().top}));
    return {anchors, disclosures:new Map([...root.querySelectorAll('details')]
        .map(detail => [reviewElementKey(detail), detail.open]))};
};
window.restoreEbookReview = function(root, state, reason) {
    if (!state) return;
    root.querySelectorAll('details').forEach(detail => {
        const key=reviewElementKey(detail);
        if(state.disclosures.has(key)) detail.open=state.disclosures.get(key);
    });
    const cards=[...root.querySelectorAll('.recommendation-item')];
    let delta=0;
    for(const anchor of state.anchors) {
        const card=cards.find(c=>c.dataset.author===anchor.author && c.dataset.title===anchor.title &&
            !c.hidden && c.getBoundingClientRect().height>0);
        if(card) {delta=card.getBoundingClientRect().top-anchor.top;break;}
    }
    if(delta) window.scrollBy({top:delta,behavior:'instant'});
    // Local diagnostics contain no book titles or author names.
    const events=window.bookpilotReviewDiagnostics ||= [];
    events.push({reason,at:Date.now(),correction:delta,disclosures:state.disclosures.size});
    if(events.length>30) events.shift();
};

/* In-place ebook research using the existing decision controls. */
const authorResearchResults = new Map();
function applyBookResearch(rec, info) {
    rec.catalog_read_support ||= rec.read_support || {supported:false, reason:''};
    rec.research = info;
    rec.read_support = info?.recommendation?.supported ? info.recommendation : rec.catalog_read_support;
}
function installAuthorResearch(authorContainer, authorContent, author, actions) {
    const button = document.createElement('button');
    button.className = 'research-author-btn';
    button.textContent = 'Research';
    button.setAttribute('aria-label', `Research ${author}`);
    actions.prepend(button);
    let busy = false;
    async function load(live = false) {
        if (busy) return;
        busy = true; button.disabled = true; button.textContent = 'Loading research…';
        const oldPanel = authorContent.querySelector('.author-research-context');
        try {
            const response = await fetch(`/api/ebook-research?author=${encodeURIComponent(author)}`, {
                method: live ? 'POST' : 'GET',
                headers: live ? {'Content-Type':'application/json'} : {},
                ...(live ? {body: JSON.stringify({lookup_missing:true})} : {})
            });
            const data = await response.json();
            if (!response.ok) throw new Error(data.error || 'Research could not be loaded.');
            authorResearchResults.set(author, data);
            // A focus refresh may have replaced the group while this request ran.
            const current=[...document.querySelectorAll('#ebookContent .author-container')]
                .find(group=>group.authorRecommendations?.[0]?.author===author);
            current?.renderResearch?.(data, true);

        } catch(error) {
            const status=document.createElement('p');status.setAttribute('role','alert');status.textContent=error.message;
            (oldPanel || authorContent).append(status);
            authorContent.classList.remove('collapsed');authorContent.classList.add('expanded');
        } finally { busy=false;button.disabled=false;button.textContent='Research'; }
    }
    function render(data, restorePosition = false) {
            // Replacing a long expanded list can move the browser's scroll anchor.
            const reviewPosition = window.captureEbookReview(authorContent);
            const header = authorContainer.querySelector('.author-header');
            const headerTop = header.getBoundingClientRect().top;
            const wasVisible = authorContainer.getBoundingClientRect().bottom > 0 && headerTop < window.innerHeight;
            const byId = new Map(data.books.map(book => [book.catalog_id, book]));
            const records = authorContainer.authorRecommendations;
            records.forEach(rec => applyBookResearch(rec, byId.get(rec.catalog_book_id)));
            const works = new Map();
            records.forEach(rec=>{
                const key=JSON.stringify(rec.research?.work_key || [rec.title,rec.author]);
                if(!works.has(key))works.set(key,rec);
            });
            authorContent.replaceChildren();
            const context = document.createElement('div');
            context.className = 'author-research-context';
            const title = document.createElement('h3');
            title.textContent = `Research for ${author}`;
            context.append(title);
            const summary = document.createElement('p');
            const choices=[...works.values()];
            summary.textContent = `${choices.length} work choices from ${data.books.length} entries · ${choices.filter(r => r.research?.story).length} descriptions · ${choices.filter(r => !r.research?.story).length} unresolved`;
            context.append(summary);
            for (const [label, titles] of [['Completed', data.context.completed], ['Saved', data.context.saved]]) {
                const details = document.createElement('details');
                const heading = document.createElement('summary'); heading.textContent = `${label} (${titles.length})`;
                const list = document.createElement('p');list.textContent = titles.join(' · ') || 'None recorded.';
                details.append(heading,list);context.append(details);
            }
            const lookup = document.createElement('button');lookup.className='action-btn';lookup.textContent='Look up missing or brief descriptions';
            lookup.title='Check up to five queued titles using cached results, Open Library, Google Books, and optional Hardcover.';
            lookup.disabled=Number.isFinite(data.remaining) ? data.remaining===0 :
                !data.books.some(b=>!(b.description || b.story) || (b.description || b.story).trim().split(/\s+/).length<50);
            lookup.onclick=()=>load(true);context.append(lookup);
            const status=document.createElement('p');status.setAttribute('role','status');
            const coverage=data.remaining ? ` ${data.remaining} missing or brief descriptions can be checked again.` : '';
            status.textContent=(data.live_calls ? `${data.live_calls} new provider request${data.live_calls===1?'':'s'}. Research saved locally.` : 'Saved descriptions and cached research.') + coverage + (data.stop_reason ? ` ${data.stop_reason}` : '');
            context.append(status);authorContent.append(context);
            const groups=new Map();
            choices.forEach(rec=>{
                const info=rec.research;
                const key=info?.group ? `${info.group_evidence}: ${info.group}` : 'Other queued books — series not identified';
                if(!groups.has(key))groups.set(key,[]);
                groups.get(key).push(rec);
            });
            for(const [name, members] of groups){
                const details=document.createElement('details');details.className='recommendation-series research-series-group';
                details.dataset.collapseKey=JSON.stringify([author,'research',name]);
                const heading=document.createElement('summary');heading.className='series-group-header';heading.textContent=`${name} (${members.length})`;
                details.append(heading);
                const summary=members.find(rec=>rec.research?.group_summary)?.research;
                if(summary){
                    const story=document.createElement('p');story.textContent=summary.group_summary;details.append(story);
                    if(summary.group_note){const note=document.createElement('p');note.textContent=summary.group_note;details.append(note);}
                }
                members.sort((a,b)=>(a.research?.position ?? 999)-(b.research?.position ?? 999) || (b.match_score ?? 0)-(a.match_score ?? 0));
                members.forEach(rec=>details.append(createRecommendationItem(rec,'ebook')));
                authorContent.append(details);
            }
            authorContent.dataset.rendered='true';
            authorContainer.classList.add('research-active');
            const toolbar=authorContainer.closest('.recommendations-container')?.querySelector('.view-toggle');
            const updateOffset=()=>authorContainer.style.setProperty('--research-toolbar-offset', `${(toolbar?.getBoundingClientRect().height || 0) + 24}px`);
            updateOffset();
            if (toolbar && !authorContainer.researchToolbarObserver) {
                authorContainer.researchToolbarObserver=new ResizeObserver(updateOffset);
                authorContainer.researchToolbarObserver.observe(toolbar);
            }
            authorContent.classList.remove('collapsed');authorContent.classList.add('expanded');
            authorContainer.querySelector('.author-toggle').textContent='▼';
            const input=authorContainer.closest('.recommendations-container')?.querySelector('.content-filter input');
            if(input)input.dispatchEvent(new Event('input'));
            if (reviewPosition.anchors.length) {
                window.restoreEbookReview(authorContent, reviewPosition, 'research-update');
            } else if (restorePosition && wasVisible) requestAnimationFrame(() => {
                if (!authorContainer.isConnected || authorContainer.hidden) return;
                const toolbar = authorContainer.closest('.recommendations-container')?.querySelector('.view-toggle');
                const visibleTop = Math.max(12, toolbar?.getBoundingClientRect().bottom + 12 || 12);
                const targetTop = Math.max(visibleTop, headerTop);
                window.scrollBy({top: header.getBoundingClientRect().top - targetTop, behavior: 'instant'});
            });
    }
    authorContainer.renderResearch=render;
    authorContainer.restoreResearch=()=>{
        const data=authorResearchResults.get(author);
        if(data)render(data,false);
    };
    button.onclick=event=>{event.stopPropagation();load();};
}

function appendBookResearch(card, info) {
    if (!info) return;
    const details=document.createElement('details');details.className='book-research';
    const heading=document.createElement('summary');heading.textContent=info.story ? 'Synopsis' : 'Synopsis unavailable';
    const story=document.createElement('p');story.textContent=info.story || info.note || 'No matching synopsis accepted.';
    details.append(heading,story);
    if(info.recommendation?.reason && !info.recommendation.supported){
        const reason=document.createElement('p');reason.textContent=info.recommendation.reason;details.append(reason);
    }
    if(info.description && info.description.length>(info.story || '').length+30){
        const full=document.createElement('details');
        const label=document.createElement('summary');label.textContent='Full source description';
        const text=document.createElement('p');text.textContent=info.description;
        full.append(label,text);details.append(full);
    }
    if(info.collection){const note=document.createElement('p');note.textContent='Collection or bundle; component coverage has not been checked.';details.append(note);}
    if(info.source){const source=document.createElement('a');source.href=info.source;source.target='_blank';source.rel='noopener noreferrer';source.textContent=info.provider || 'Research source';details.append(source);}
    if(info.note && info.story){const note=document.createElement('p');note.textContent=info.note;details.append(note);}
    card.querySelector('.recommendation-more').before(details);
    card.dataset.search=[card.dataset.search||'',info.story].join(' ');
}
