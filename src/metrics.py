from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import time
from common import read_json
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path!='/metrics':self.send_error(404);return
        m=read_json('metrics.json',{});c=read_json('collector.json',{});now=time.time()
        fields={'smartbike_pipeline_ready':int(bool(m)),'smartbike_last_success_age_seconds':now-m['last_success'] if m else 0,'smartbike_collector_ok':int(bool(c) and not c.get('error') and now-c.get('last_poll',0)<180)}
        for k in ['batch_rows','bronze_total','accepted','rejected','duration_seconds','stations','at_risk','ml_covered','transfer_bikes']:fields['smartbike_'+k]=m.get(k,0)
        data='\n'.join(f'# TYPE {k} gauge\n{k} {v}' for k,v in fields.items())+'\n';b=data.encode();self.send_response(200);self.send_header('Content-Type','text/plain; version=0.0.4');self.end_headers();self.wfile.write(b)
ThreadingHTTPServer(('0.0.0.0',9100),Handler).serve_forever()
