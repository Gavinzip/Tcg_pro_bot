"""Daily reporting must remain scoped, frozen, exact and read-only."""
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from runtime.event_leaderboards.builder_daily_stats import read_report, BuilderDailyStatsHTTP, ReportUnavailable, MAX_SAFE

B='0x'+'1'*64
OTHER='0x'+'2'*64
CONTRACT='0x'+'3'*40
EVENT='bnb-renaiss-2026'
DAY=__import__('datetime').datetime(2026,11,25,tzinfo=__import__('datetime').timezone.utc).timestamp().__int__()  # 2026-11-25 00:00 UTC

class DailyStatsTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='builder-stats-')
        self.addCleanup(self.temp.cleanup)
        self.path=str(Path(self.temp.name)/'events.sqlite')
        self.db=sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript('''
        CREATE TABLE event_current(event_id TEXT,revision INTEGER);
        CREATE TABLE event_definitions(event_id TEXT,revision INTEGER,definition TEXT);
        CREATE TABLE snapshots(snapshot_id TEXT,event_id TEXT,revision INTEGER,created_seq INTEGER,metadata TEXT);
        CREATE TABLE ledger(event_id TEXT,revision INTEGER,chain_id INTEGER,tx_hash TEXT,log_index INTEGER,payload TEXT);
        CREATE TABLE ledger_insertions(insertion_id INTEGER,event_id TEXT,revision INTEGER,chain_id INTEGER,tx_hash TEXT,log_index INTEGER);
        CREATE TABLE event_state(event_id TEXT,revision INTEGER,last_error TEXT);
        CREATE TABLE snapshot_checkout_rows(snapshot_id TEXT,payload TEXT);
        ''')
        self.definition={'event_id':EVENT,'builder':B,'chain_id':56,'token_decimals':18,'start_ts':DAY-86400,'end_ts':None,'contracts':[CONTRACT]}
        self.meta={'snapshot_id':'s1','generated_at':'2026-11-26T00:00:00Z','data_through_at':'2026-11-26T00:00:00Z','through_block':99,'checkout_evidence_storage':'ledger_range_v2','ledger_insertion_watermark':50,'checkout_evidence_supported':True}
        self.db.execute('INSERT INTO event_current VALUES(?,1)',(EVENT,))
        self.db.execute('INSERT INTO event_definitions VALUES(?,1,?)',(EVENT,json.dumps(self.definition)))
        self.save_meta()
    def save_meta(self):
        self.db.execute('DELETE FROM snapshots')
        self.db.execute('INSERT INTO snapshots VALUES(?,?,1,1,?)',('s1',EVENT,json.dumps(self.meta)))
        self.db.commit()
    def row(self,i=1,**changes):
        row={'builder':B,'timestamp':DAY+6*3600,'block_number':90,'pack_contract':CONTRACT,'pack_id':'0x'+'4'*64,'tx_hash':f'tx{i}','draw_count':5,'paid_amount_raw':str(140*10**18)}
        row.update(changes)
        return row
    def insert(self,i=1,*,event=EVENT,revision=1,chain=56,insertion=None,**changes):
        row=self.row(i,**changes)
        self.db.execute('INSERT INTO ledger VALUES(?,?,?,?,?,?)',(event,revision,chain,row['tx_hash'],i,json.dumps(row)))
        self.db.execute('INSERT INTO ledger_insertions VALUES(?,?,?,?,?,?)',(i if insertion is None else insertion,event,revision,chain,row['tx_hash'],i))
        self.db.commit()
    def read(self,end=None):
        return read_report(self.path,EVENT,B,'2026-11-25T06:00:00Z',end)
    def test_batched_draws_and_taipei_midnight_and_cutoffs(self):
        self.insert(1,timestamp=DAY+6*3600-1,draw_count=8)
        self.insert(2,timestamp=DAY+6*3600,draw_count=10)
        self.insert(3,timestamp=DAY+16*3600,draw_count=7)
        self.insert(4,timestamp=DAY+18*3600,draw_count=3)
        report=self.read('2026-11-25T18:00:00Z')
        self.assertEqual(report['totals']['sourceDraws'],28)
        self.assertEqual(report['totals']['activityDraws'],17)
        self.assertEqual([r['date'] for r in report['rows']],['2026-11-25','2026-11-26'])
        self.assertEqual(report['rows'][0]['activityDraws'],10)
        self.assertEqual(report['rows'][0]['transactions'],2)
        self.assertNotIn('wallet',json.dumps(report))
        self.assertNotIn('tx1',json.dumps(report))
    def test_event_revision_chain_contract_builder_watermark_and_block_isolation(self):
        self.insert(1)
        self.insert(2,event='elsewhere')
        self.insert(3,revision=2)
        self.insert(4,chain=1)
        self.insert(5,builder=OTHER)
        self.insert(6,pack_contract='other')
        self.insert(7,insertion=51)
        self.insert(8,block_number=100)
        self.insert(9,timestamp=DAY+86401)
        self.assertEqual(self.read()['totals']['sourceDraws'],5)
        with self.assertRaises(ValueError):read_report(self.path,EVENT,OTHER,'2026-11-25T06:00:00Z')
    def test_late_repair_does_not_change_frozen_report(self):
        self.insert(1)
        before=self.read()
        self.insert(2,insertion=51,timestamp=DAY+1)
        self.assertEqual(self.read(),before)
    def test_missing_watermark_and_no_snapshot_fail_closed(self):
        self.meta.pop('ledger_insertion_watermark');self.save_meta()
        with self.assertRaises(ReportUnavailable):self.read()
        self.db.execute('DELETE FROM snapshots');self.db.commit()
        with self.assertRaises(ReportUnavailable):self.read()
    def test_missing_db_not_created_and_query_does_not_write(self):
        missing=Path(self.temp.name)/'missing.sqlite'
        with self.assertRaises(sqlite3.Error):read_report(missing,EVENT,B,'2026-11-25T06:00:00Z')
        self.assertFalse(missing.exists())
        self.insert(1)
        before=Path(self.path).read_bytes();self.read()
        self.assertEqual(Path(self.path).read_bytes(),before)
    def test_exact_safe_integer_and_overflow(self):
        self.insert(1,draw_count=MAX_SAFE)
        self.assertEqual(self.read()['totals']['sourceDraws'],MAX_SAFE)
        self.insert(2,draw_count=1)
        with self.assertRaises(ReportUnavailable):self.read()
    def test_unsupported_and_frozen_final_storage(self):
        self.meta.pop('checkout_evidence_storage');self.save_meta()
        self.db.execute('INSERT INTO snapshot_checkout_rows VALUES(?,?)',('s1',json.dumps(self.row())))
        self.db.commit();self.assertEqual(self.read()['totals']['sourceDraws'],5)
        self.meta['checkout_evidence_storage']='unknown';self.save_meta()
        with self.assertRaises(ReportUnavailable):self.read()
    def test_auth_disabled_scope_limits_and_invalid_query(self):
        handler=BuilderDailyStatsHTTP();path=f'/v1/leaderboards/{EVENT}/builder-daily-stats'
        q={'builder':[B],'activity_start_at':['2026-11-25T06:00:00Z']}
        with patch.dict(os.environ,{'EVENT_BUILDER_STATS_REPORT_TOKEN':''}):
            self.assertEqual(handler.dispatch(path,q,'')[0],401)
        with patch.dict(os.environ,{'EVENT_BUILDER_STATS_REPORT_TOKEN':'report-only','EVENT_LEADERBOARD_DB_PATH':self.path}):
            self.assertEqual(handler.dispatch(path,q,'Bearer other')[0],401)
            self.assertEqual(handler.dispatch(path,{**q,'builder':[B,B]},'Bearer report-only')[0],400)
            self.assertEqual(handler.dispatch(path,{**q,'all':['true']},'Bearer report-only')[0],400)
            self.assertEqual(handler.dispatch(path,{'builder':[B],'activity_start_at':['bad']},'Bearer report-only')[0],400)
            self.assertEqual(handler.dispatch(path.replace(EVENT,'other'),q,'Bearer report-only')[0],404)
            handler._gate.acquire();handler._gate.acquire()
            self.assertEqual(handler.dispatch(path,q,'Bearer report-only')[0],429)
            handler._gate.release();handler._gate.release()
            self.assertEqual(handler.dispatch(path,q,'Bearer report-only')[0],200)
            handler._requests=[__import__('time').monotonic()]*30
            self.assertEqual(handler.dispatch(path,q,'Bearer report-only')[0],429)
    def test_real_http_route_auth_and_no_store(self):
        import profile_api
        import threading
        import urllib.request
        import urllib.error
        handler=BuilderDailyStatsHTTP()
        with patch.object(profile_api, 'API_TOKEN', 'internal'), patch.object(profile_api, 'LEADERBOARD_CLIENT_TOKENS', {'site':'website'}), patch.object(profile_api, '_BUILDER_STATS',handler), patch.dict(os.environ, {'EVENT_BUILDER_STATS_REPORT_TOKEN':'report-only','EVENT_LEADERBOARD_DB_PATH':self.path,'EVENT_LEADERBOARD_API_ENABLED':'1'}):
            server=profile_api.ProfileApiServer(('127.0.0.1',0),profile_api.ProfileApiHandler)
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            try:
                base='http://127.0.0.1:'+str(server.server_address[1])
                query='?builder='+B+'&activity_start_at=2026-11-25T06:00:00Z'
                req=urllib.request.Request(base+'/v1/leaderboards/'+EVENT+'/builder-daily-stats'+query,headers={'Authorization':'Bearer report-only'})
                with urllib.request.urlopen(req,timeout=3) as response:
                    self.assertEqual(response.status,200)
                    self.assertEqual(response.headers['Cache-Control'],'no-store')
                    self.assertEqual(json.load(response)['totals']['sourceDraws'],0)
                for path in ['/v1/leaderboards/'+EVENT,'/v1/profile?wallet=0x'+'1'*40]:
                    req=urllib.request.Request(base+path,headers={'Authorization':'Bearer report-only'})
                    with self.assertRaises(urllib.error.HTTPError) as caught:urllib.request.urlopen(req,timeout=3)
                    self.assertEqual(caught.exception.code,401)
                handler._requests=[__import__('time').monotonic()]*30
                with self.assertRaises(urllib.error.HTTPError) as caught:urllib.request.urlopen(urllib.request.Request(base+'/v1/leaderboards/'+EVENT+'/builder-daily-stats'+query,headers={'Authorization':'Bearer report-only'}),timeout=3)
                self.assertEqual(caught.exception.code,429)
                self.assertEqual(caught.exception.headers['Retry-After'],'60')
            finally:
                server.shutdown();server.server_close();thread.join()

    def test_corrupt_stored_metadata_is_service_failure(self):
        self.db.execute("UPDATE snapshots SET metadata='broken'");self.db.commit()
        with patch.dict(os.environ,{'EVENT_BUILDER_STATS_REPORT_TOKEN':'report-only','EVENT_LEADERBOARD_DB_PATH':self.path}):
            status,payload=BuilderDailyStatsHTTP().dispatch('/v1/leaderboards/'+EVENT+'/builder-daily-stats',{'builder':[B],'activity_start_at':['2026-11-25T06:00:00Z']},'Bearer report-only')
            self.assertEqual(status,503)
            self.assertEqual(payload,{'error':'report_unavailable'})

    def test_payment_sums_exact_discounted_amount_and_activity_boundaries(self):
        self.insert(1,timestamp=DAY+6*3600-1,paid_amount_raw=str(128*10**18))
        self.insert(2,draw_count=10,paid_amount_raw='123456789012345678901')
        self.insert(3,timestamp=DAY+18*3600,paid_amount_raw=str(28*10**18))
        result=self.read('2026-11-25T18:00:00Z')
        self.assertEqual(result['currency'],'USDT')
        self.assertEqual(result['totals']['sourcePaidAmountRaw'],'279456789012345678901')
        self.assertEqual(result['totals']['activityPaidAmountRaw'],'123456789012345678901')
        self.assertEqual(sum(int(r['sourcePaidAmountRaw']) for r in result['rows']),279456789012345678901)
        self.assertEqual(result['tokenDecimals'],18)

    def test_malformed_or_missing_payment_cannot_be_reported_as_zero(self):
        self.insert(1,paid_amount_raw=None)
        with self.assertRaises(ReportUnavailable):self.read()

    def test_report_token_cannot_access_existing_routes(self):
        from runtime.profile_api_auth import authorized
        self.assertFalse(authorized('Bearer report-only',profile_token='internal',leaderboard_clients={'site':'website'},leaderboard=True))
        self.assertFalse(authorized('Bearer report-only',profile_token='internal',leaderboard_clients={'site':'website'},leaderboard=False))

if __name__=='__main__':unittest.main()
