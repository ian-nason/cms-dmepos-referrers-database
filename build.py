"""Sequential lossless CMS importer: immutable gzip sources, bounded memory/spill, 5 GiB reserve."""
from pathlib import Path
import csv,gzip,json,hashlib,shutil,datetime,time,threading,os
import requests,duckdb
ROOT=Path(__file__).resolve().parent
PLAN=json.loads((ROOT/'utilization-plan.json' if (ROOT/'utilization-plan.json').exists() else ROOT.parent/'cms-registry/staging/cms-dmepos/utilization-plan.json').read_text())
RESERVE=5*1024**3
def q(x):return '"'+x.replace('"','""')+'"'
def dump(p,v):p.write_text(json.dumps(v,indent=2))
def sha(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return h.hexdigest()
def api(url,params=None):
 for i in range(4):
  try:
   r=requests.get(url,params=params,timeout=(20,90));r.raise_for_status();return r.json()
  except requests.RequestException:
   if i==3:raise
   time.sleep(2)
def run(family):
 root=ROOT/family;root.mkdir(exist_ok=True);sources=root/'sources';sources.mkdir(exist_ok=True)
 items=sorted([x for x in PLAN['files'] if x['family']==family],key=lambda x:-x['year'])
 dump(root/'plan.json',dict(scope=f'Complete official {family} editions CY2014–2024; Original Medicare FFS; no MA',files=items,source_catalog_sha256=PLAN['source_catalog_sha256']))
 db=root/(family+'.duckdb')
 c=duckdb.connect(str(db),config={'threads':'1','memory_limit':'512MiB','max_temp_directory_size':'512MiB','temp_directory':str(root/'spill')})
 c.execute('create table if not exists _metadata(table_name varchar primary key,row_count bigint,description varchar,source_url varchar,built_at timestamp)')
 c.execute('create table if not exists _columns(table_name varchar,column_name varchar,data_type varchar,description varchar)')
 c.execute('create table if not exists _source_receipts(table_name varchar primary key,sha256 varchar,bytes bigint,api_id varchar)')
 for item in items:
  table=item['table'];receipt=sources/(table+'.json');target=sources/(table+'.csv.gz');valid=root/(table+'.validation.json')
  if valid.exists():
   v=json.loads(valid.read_text());assert sha(target)==v['gzip_sha256'];assert c.execute('select count(*) from '+q(table)).fetchone()[0]==item['rows'];print('RESUME',table,flush=True);continue
  before=shutil.disk_usage(root).free
  # Conservative per-edition bound: compressed source <= original + overhead,
  # database/WAL allowance twice source, and bounded spill, always beyond reserve.
  required=RESERVE+3*item['bytes']+600*1024**2
  assert before>=required,(table,'disk preflight',before,required)
  observed=[before];stop=threading.Event()
  def watch():
   while not stop.wait(.25):
    free=shutil.disk_usage(root).free;observed.append(free)
    if free<RESERVE:c.interrupt()
  thread=threading.Thread(target=watch,daemon=True);thread.start()
  try:
   if not receipt.exists():
    assert not target.exists(),'Inspect orphan archive before resume'
    h=hashlib.sha256();n=0
    with requests.get(item['url'],stream=True,timeout=(20,90),headers={'Accept-Encoding':'identity'}) as r:
     r.raise_for_status()
     with target.open('xb') as raw,gzip.GzipFile(filename='',fileobj=raw,mode='wb',mtime=0,compresslevel=6) as out:
      for b in r.iter_content(1048576):
       n+=len(b);assert n<=item['bytes'];assert shutil.disk_usage(root).free>=RESERVE+len(b);out.write(b);h.update(b)
    assert n==item['bytes'];dump(receipt,dict(url=item['url'],bytes=n,sha256=h.hexdigest(),gzip_sha256=sha(target),gzip_bytes=target.stat().st_size,retrieved_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()))
   rec=json.loads(receipt.read_text());assert rec['url']==item['url'];assert sha(target)==rec['gzip_sha256']
   h=hashlib.sha256();n=0
   with gzip.open(target,'rb') as f:
    for b in iter(lambda:f.read(1048576),b''):h.update(b);n+=len(b)
   assert h.hexdigest()==rec['sha256'] and n==item['bytes']
   with gzip.open(target,'rt',encoding='utf-8-sig',newline='') as f:header=next(csv.reader(f))
   assert len(set(x.lower() for x in header))==len(header)
   existing=c.execute('select sha256 from _source_receipts where table_name=?',[table]).fetchone()
   if not existing:
    c.execute('begin')
    c.execute('create table '+q(table)+' as select *, ?::integer source_year, ?::varchar source_dataset_id from read_csv(?,header=true,all_varchar=true,strict_mode=true,ignore_errors=false,force_not_null=?)',[item['year'],item['api_id'],str(target),header])
    assert c.execute('select count(*) from '+q(table)).fetchone()[0]==item['rows']
    c.execute('insert into _metadata values(?,?,?,?,current_timestamp)',[table,item['rows'],item['title'],item['url']])
    c.executemany('insert into _columns values(?,?,?,?)',[(table,k,'VARCHAR','Original CMS value; blanks and suppression preserved') for k in header]+[(table,'source_year','INTEGER','Calendar year of source'),(table,'source_dataset_id','VARCHAR','CMS API edition identifier')])
    c.execute('insert into _source_receipts values(?,?,?,?)',[table,rec['sha256'],rec['bytes'],item['api_id']]);c.execute('commit');c.execute('checkpoint')
   else:assert existing[0]==rec['sha256']
   # Independent Python CSV parser compares EVERY cell, streaming ordered physical rows.
   cursor=c.execute('select '+','.join(map(q,header))+' from '+q(table)+' order by rowid');count=0;blanks={k:0 for k in header}
   with gzip.open(target,'rt',encoding='utf-8-sig',newline='') as f:
    rows=csv.reader(f);assert next(rows)==header
    while batch:=cursor.fetchmany(4096):
     for actual in batch:
      expected=next(rows);assert tuple(expected)==actual,(table,count,'cell mismatch');count+=1
      for k,v in zip(header,expected):blanks[k]+=v==''
    assert next(rows,None) is None
   assert count==item['rows']
   base='https://data.cms.gov/data-api/v1/dataset/'+item['api_id']+'/data'
   stats=api(base+'/stats');assert stats['total_rows']==count
   samples=api(base,{'offset':count//2,'size':3});assert len(samples)==3
   for row in samples:
    assert set(row)==set(header)
    assert c.execute('select count(*) from '+q(table)+' where '+' and '.join(q(k)+' = ?' for k in header),[str(row[k]) if row[k] is not None else '' for k in header]).fetchone()[0]==1
   keys=['Suplr_NPI' if family.startswith('supplier') else 'Rfrg_NPI']
   if '_and_service' in family:keys+=['HCPCS_Cd','Suplr_Rentl_Ind']
   assert all(k in header for k in keys),(table,keys,header)
   dup=c.execute('select count(*) from (select '+','.join(map(q,keys))+' from '+q(table)+' group by all having count(*)>1)').fetchone()[0];assert dup==0
   observed.append(shutil.disk_usage(root).free)
   dump(valid,dict(status='passed',table=table,year=item['year'],rows=count,source_sha256=rec['sha256'],gzip_sha256=rec['gzip_sha256'],full_cell_equality=True,unique_grain=keys,blank_cells=blanks,api_stats=stats,api_middle_sample=samples,columns=header,disk=dict(free_before=before,minimum_free=min(observed),peak_additional=before-min(observed),preflight_required=required,reserve=RESERVE),database_bytes=db.stat().st_size))
   print('PASS',table,count,'source',item['bytes'],'gzip',target.stat().st_size,'db',db.stat().st_size,'peak',before-min(observed),'free',min(observed),flush=True)
  finally:stop.set();thread.join()
 c.execute('create or replace view '+q(family)+' as '+' union all by name '.join('select * from '+q(x['table']) for x in items));c.execute('checkpoint');c.close()
 dump(root/'VALIDATED.json',dict(status='validated; publication and public R/Python gates pending',family=family,years=[x['year'] for x in items],rows=sum(x['rows'] for x in items),database_sha256=sha(db),database_bytes=db.stat().st_size,plan_sha256=sha(root/'plan.json')))
 print('COMPLETE',family,flush=True)
if __name__=='__main__':
 lock=ROOT/'run.lock'
 with lock.open('x') as f:f.write(str(os.getpid()))
 try:
  import sys
  for family in (sys.argv[1:] or ['supplier','referring_provider','supplier_and_service','referring_provider_and_service']):run(family)
 finally:lock.unlink()
