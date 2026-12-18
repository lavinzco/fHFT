import tempfile,unittest
from record_trades import *

class TapeTest(unittest.TestCase):
    def setUp(self):
        self.tr=dict(trade_id=1,market_id=109,timestamp=1797408781234,is_maker_ask=True,price="89.002",size="3.10")
        self.frame=dict(type="update/trade",nonce=123,trades=[self.tr])
        self.counts=Counter()

    def rows(self,since=0):
        return list(records("lighter",self.frame,{109:("COIN","COIN")},time.time_ns(),"s",since,self.counts))

    def test_qfex(self):
        tr=dict(type="trade",symbol="COIN-USD",trade_id="abc",time="2026-12-16T08:12:08.182108748Z",
                size="2",price="94.1",side="SELL",execution_type="NEW",sequence=1)
        r=list(records("qfex",tr,{"COIN-USD":("COIN","COIN-USD")},time.time_ns(),"s",0,self.counts))[0]
        self.assertEqual(r["exch_ts_ns"],1797408728182108748)
        self.assertEqual((r["side"],r["sequence"]),("SELL",1))

    def test_lighter(self):
        self.frame.update(liquidation_trades=[dict(self.tr,trade_id=2,is_maker_ask=False,type="liquidation")])
        a,b=self.rows()
        self.assertEqual((a["side"],b["side"],b["execution_type"]),("BUY","SELL","LIQUIDATION"))
        self.assertEqual(a["exch_ts_ns"],1797408781234000000)

    def test_reconnect(self):
        self.frame["type"]="subscribed/trade"
        self.assertEqual(self.rows(1797408781235000000),[])
        self.assertEqual(self.rows(1797408781233000000)[0]["source"],"snapshot")
        self.assertEqual(self.counts["old_snapshot"],1)

    def test_invalid(self):
        for bad in ["NaN","inf","0","-1"]:
            self.tr["price"]=bad
            self.assertEqual(self.rows(),[])
        self.assertEqual(self.counts["rejected"],4)

    def test_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            a=Store(Path(tmp));r=self.rows()
            self.assertEqual(a.add(r+r),1)
            a.db.close()
            b=Store(Path(tmp))
            self.assertEqual(b.add(r),0)
            self.assertEqual(b.db.execute("SELECT count(*) FROM tape WHERE body IS NOT NULL").fetchone()[0],1)
            b.db.close()

    @unittest.skipUnless(os.name=='posix','production Linux parquet test')
    def test_parquet(self):
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as tmp:
            a=Store(Path(tmp));r=self.rows()
            a.add(r);a.db.close()
            b=Store(Path(tmp))
            self.assertEqual(b.flush(),1)
            self.assertEqual(b.add(r),0)
            self.assertEqual(b.flush(),0)
            files=list(Path(tmp).rglob("*.parquet"))
            self.assertEqual(len(files),1)
            self.assertEqual(pq.ParquetFile(files[0]).read().to_pylist(),r)
            b.db.close()

if __name__=="__main__":unittest.main()
