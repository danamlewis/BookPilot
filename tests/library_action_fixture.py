"""Isolated UI regression fixture: no real library endpoints or reading database.
Run from the repository with `python tests/library_action_fixture.py`, then visit
http://127.0.0.1:5002. First hold simulates signed out; second simulates success.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json

ROOT = Path(__file__).resolve().parents[1]
held = False
item = dict(id=1, title='Prototype test book (no real hold)', author='Test Author', format='ebook',
            cover_url='', series='', subjects=[], reason='', similar_books=[], description='Isolated browser test.',
            full_description=True, first_seen='2026-10-13T00:00:00Z', bucket='review', library_activity=None,
            libraries=[dict(source_id=1,item_id=1,library='Prototype test library',genre='Historical Fiction',
                            url='https://prototype.invalid/media/1',available=False,holdable=True,holds_count=3,checked_at='2026-10-13T00:00:00Z')])
source = dict(id=1,name='Prototype test library',url='https://prototype.invalid/search',genre='Historical Fiction',
              format='ebook',english_only=True,weekly=False,last_checked='2026-10-13T00:00:00Z',last_error=None)
SIMULATOR = '''<script>
let simulatedCalls=0;
window.addEventListener('message', async event=>{
 if(event.source!==window || event.data?.channel!=='bookpilot-library-request')return;
 const {id,type}=event.data;
 let result={ready:true};
 if(type==='bookpilot-action'){
  simulatedCalls++;
  result={outcome:'failed',message:'Prototype test: not signed in. No library request was sent.'};
  if(simulatedCalls>1){await fetch('/fixture/complete',{method:'POST'});result={outcome:'success',message:'Prototype test: hold confirmed. No real library was contacted.'};}
 }
 window.postMessage({channel:'bookpilot-library-response',id,result},location.origin);
});
</script>'''

class Handler(BaseHTTPRequestHandler):
    def reply(self, data, content_type='application/json'):
        payload = data.encode() if isinstance(data,str) else json.dumps(data).encode()
        self.send_response(200);self.send_header('Content-Type',content_type);self.end_headers();self.wfile.write(payload)

    def do_GET(self):
        if self.path in ('/', '/library-arrivals'):
            from jinja2 import Environment, FileSystemLoader
            env = Environment(loader=FileSystemLoader(ROOT/'web/templates'), autoescape=True)
            html = env.get_template('arrivals.html').render(genres=['Fiction'], defaults={})
            html=html.replace('<h1>BookPilot</h1>','<h1>BookPilot · isolated test</h1>').replace('<script src="/static/library-actions.js">',SIMULATOR+'<script src="/static/library-actions.js">')
            self.reply(html,'text/html')
        elif self.path == '/static/library-actions.js':
            self.reply((ROOT/'web/static/library-actions.js').read_text(),'text/javascript')
        elif self.path == '/api/arrivals':
            current=dict(item)
            if held:current.update(bucket='library', library_activity=dict(id=1,action='hold',status='confirmed',label='On hold'))
            self.reply(dict(sources=[source],items=[current],counts={},job=None))
        elif self.path == '/api/arrivals/job':self.reply(dict(job=None))
        else:self.send_error(404)

    def do_POST(self):
        global held
        self.rfile.read(int(self.headers.get('Content-Length','0')))
        if self.path == '/api/library-actions/prepare':self.reply(dict(token='fixture-only-token'))
        elif self.path == '/fixture/complete':held=True;self.reply(dict(success=True))
        else:self.send_error(404)

if __name__ == '__main__':
    ThreadingHTTPServer(('127.0.0.1',5002),Handler).serve_forever()
