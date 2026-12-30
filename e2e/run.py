"""End-to-end PG WAL -> RisingWave -> native PG upsert, disposable runner only."""
import os
import time
import subprocess
import json
import signal
from pathlib import Path

import psycopg2
from metrics import snapshot, summarize
from observe import BarrierSeries

temp = Path(os.environ['RUNNER_TEMP'])
mode = os.environ['MODE']
smoke = mode == 'smoke'
limit = int(os.getenv('LIMIT','10'))
n = int(os.getenv('ROWS', '12000' if smoke else '311000'))
assert n > 0 and limit in (10,20,40)
host = '127.0.0.1'
password = os.environ['PGPASSWORD']
port = 55432
art = temp/'evidence'
art.mkdir(exist_ok=True)
def dump(name, obj):
    (art/(name+'.json')).write_text(json.dumps(obj,indent=2,default=str)+'\n')
def query(con, stmt, args=None):
    with con.cursor() as cur:
        cur.execute(stmt, args)
        return cur.fetchall() if cur.description else cur.rowcount
def scalar(con, stmt, args=None):
    return query(con, stmt, args)[0][0]

pg = psycopg2.connect(host=host,port=port,user='postgres',dbname='postgres',password=password)
pg.autocommit = True
assert scalar(pg,'SHOW track_commit_timestamp') == 'on'
assert scalar(pg,'SHOW wal_level') == 'logical'
config = temp/'trial.toml'
config.write_text("""[server]
metrics_level = "Debug"
telemetry_enabled = false
[system]
barrier_interval_ms = 1000
checkpoint_frequency = 1
[streaming.developer]
chunk_size = 1536
exchange_initial_permits = 12288
""" + ('' if smoke else f'materialize_cache_lookup_concurrency = {limit}\n'))
print('TRIAL',mode,limit,n,config.read_text())
rw = None
proc = None
def start(name):
    global rw, proc
    log = (temp/(name+'.log')).open('w')
    proc = subprocess.Popen([os.environ['RW_BIN'],'single_node','--store-directory',str(temp/'trial'),
                        '--config-path',str(config),'--parallelism','4','--listen-addr',host+':4566',
                        '--prometheus-listener-addr',host+':1234'],
                        stdout=log,stderr=subprocess.STDOUT)
    for _ in range(180):
        if proc.poll() is not None:
            raise RuntimeError(f'RisingWave exited {proc.returncode}')
        try:
            rw=psycopg2.connect(host=host,port=4566,user='root',dbname='dev',password='',connect_timeout=3,sslmode='disable')
            rw.autocommit=True
            print('READY',scalar(rw,'select version()'))
            return
        except psycopg2.Error:
            time.sleep(1)
    raise RuntimeError('RisingWave not ready')
def stop():
    if rw and not rw.closed:
        rw.close()
    if proc and proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=45)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
def wait_for(sql, desired, seconds=450):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        if proc.poll() is not None:
            raise RuntimeError('RisingWave exited early')
        if scalar(pg,sql)==desired:
            return
        time.sleep(0.25)
    raise TimeoutError(sql)
def run():
    query(pg,"""CREATE TABLE src(id int PRIMARY KEY, v int NOT NULL, payload varchar NOT NULL);
        ALTER TABLE src REPLICA IDENTITY FULL;
        CREATE PUBLICATION bench_pub FOR TABLE public.src;
        CREATE TABLE dst(LIKE src INCLUDING ALL);
        CREATE TABLE origin(marker int PRIMARY KEY);
        CREATE TABLE gone(id int PRIMARY KEY, v int NOT NULL);
        CREATE FUNCTION capture() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO gone SELECT id,v FROM deleted WHERE id>0; RETURN NULL; END $$;
        CREATE TRIGGER capture_del AFTER DELETE ON dst REFERENCING OLD TABLE AS deleted
        FOR EACH STATEMENT EXECUTE FUNCTION capture();""")
    # A permutation prevents monotonically increasing PKs in the upstream WAL.
    assert query(pg,"""INSERT INTO src SELECT k,k+1,md5(k::text)||md5((k+1)::text)
        FROM (SELECT (1+(i::bigint*100003) %% %s)::int k FROM generate_series(0,%s) AS i) p""",(n,n-1))==n
    start('seed')
    query(rw,"SET streaming_parallelism=4")
    query(rw,f"""CREATE SOURCE s WITH (connector='postgres-cdc',hostname='{host}',port='{port}',
        username='postgres',password='{password}',database.name='postgres',schema.name='public',
        publication.name='bench_pub',publication.create.enable='false',slot.name='bench_slot')""")
    print('CREATED SOURCE')
    query(rw,"CREATE TABLE rw_input (*) FROM s TABLE 'public.src'")
    print('CREATED TABLE')
    query(rw,f"""CREATE SINK out_pg FROM rw_input WITH (connector='postgres',
        host='{host}', port='{port}', user='postgres', password='{password}', database='postgres',
        table='dst',type='upsert',primary_key='id')""")
    print('CREATED SINK')
    wait_for('SELECT count(*) FROM dst',n,720)
    assert scalar(pg,'SELECT NOT EXISTS(SELECT 1 FROM src s FULL JOIN dst d USING(id) WHERE s.v IS DISTINCT FROM d.v OR s.payload IS DISTINCT FROM d.payload)')
    query(rw,'FLUSH')
    print('VERIFIED initial replication, restarting to drop caches')
    stop()
    time.sleep(2)
    if os.environ.get("RW_STATE_STORE"):
        from urllib.parse import urlsplit
        import boto3
        loc=urlsplit(os.environ['RW_STATE_STORE'])
        client=boto3.client('s3',endpoint_url='http://127.0.0.1:9000',region_name='us-east-1',
            aws_access_key_id=loc.username, aws_secret_access_key=loc.password)
        items=client.list_objects_v2(Bucket='bench')
        objects=items['KeyCount']
        print('MINIO_OBJECTS',objects)
        assert objects > 0, "Hummock did not write to MinIO"
    start('delete')
    # Sentinel confirms that the recovered CDC source and sink are live.
    query(pg,"INSERT INTO src VALUES(-1,0,'ready')")
    wait_for("SELECT count(*) FROM dst WHERE id=-1",1,150)
    query(pg,"DELETE FROM src WHERE id=-1")
    wait_for("SELECT count(*) FROM dst WHERE id=-1",0,90)
    table_id=scalar(rw,"SELECT id FROM rw_catalog.rw_tables WHERE name='rw_input'")
    db_id=scalar(rw,"SELECT id FROM rw_catalog.rw_databases WHERE name='dev'")
    sink_id=scalar(rw,"SELECT id FROM rw_catalog.rw_sinks WHERE name='out_pg'")
    try:
        topology=query(rw,"""SELECT fragment_id,flags,parallelism FROM rw_catalog.rw_fragment_parallelism
                          WHERE name='rw_input'""")
        print('TOPOLOGY',topology)
    except psycopg2.Error as e:
        print('CATALOG',str(e))
        topology=[]
    time.sleep(3)
    before=snapshot()
    dump('before',before)
    print('DATABASE',db_id,'TABLE',table_id,'SINK',sink_id)
    series=BarrierSeries(db_id,before)
    started=time.monotonic()
    with pg.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("INSERT INTO origin VALUES (1)")
        cur.execute("DELETE FROM src")
        assert cur.rowcount == n
        cur.execute("COMMIT")
    txn_seconds=time.monotonic()-started
    t0=scalar(pg,"SELECT pg_xact_commit_timestamp(xmin) FROM origin")
    assert t0
    print('DELETE COMMIT',t0,'transaction_s',txn_seconds)
    wait_for("SELECT NOT EXISTS(SELECT 1 FROM dst LIMIT 1)", True,900)
    # Capture the barrier that commits the last sink group.
    time.sleep(2)
    series.stop()
    after=snapshot()
    dump('after',after)
    commit_groups = query(pg,"""SELECT pg_xact_commit_timestamp(xmin), count(*)
       FROM gone GROUP BY xmin ORDER BY 1""")
    assert sum(cnt for _,cnt in commit_groups)==n
    assert scalar(pg,"SELECT count(*) FROM gone WHERE id BETWEEN 1 AND %s AND v = id+1",(n,))==n
    assert scalar(pg,"SELECT count(*) FROM dst")==0
    assert scalar(pg,"SELECT count(*) FROM src")==0
    assert scalar(rw,"SELECT count(*) FROM rw_input")==0
    # Per-row latencies use source and downstream commit timestamps from the same PG clock.
    lags=[]
    for stamp,count in commit_groups:
        assert stamp is not None and stamp>=t0
        lags.extend([(stamp-t0).total_seconds()]*count)
    dump("sink_commits",dict(source_commit=t0,sink_commit_groups=commit_groups))
    summary=summarize(before,after,table_id=table_id,sink_id=sink_id,database_id=db_id)
    summary.update(series.result(after))
    dump('barrier_series',dict(samples=series.seq,errors=series.errors))
    summary.update(rows=n,limit=limit,mode=mode,source_txn_s=txn_seconds,
          sink_first_s=lags[0],sink_p50_s=lags[(n-1)//2],sink_p99_s=lags[(n*99-1)//100],
          sink_last_s=lags[-1],sink_txns=len(commit_groups),remaining=0,topology=topology,
          verified_keys=n,storage=('MinIO' if os.environ.get('RW_STATE_STORE') else 'fs'))
    dump('summary',summary)
    print('HISTOGRAM_DATA',json.dumps(summary['barrier_buckets']))
    print('E2E_RESULT', json.dumps({k:v for k,v in summary.items() if 'buckets' not in k},default=str))
    assert any('MVIEW' in flags and par==4 for _,flags,par in topology), 'Expected four Materialize actors'
    assert len(summary['actor_labels'])==4
    assert summary['barrier_count'] and summary['barrier_p99_s'] is not None, 'No barrier observations'
    assert summary['cache_total'] and summary['cache_total'] >= n, 'No evidence of old-row lookups'
try:
    run()
finally:
    stop()
