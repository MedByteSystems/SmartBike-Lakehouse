import os,sys,tempfile,unittest,csv,json
from pathlib import Path
os.environ['SMARTBIKE_ROOT']=tempfile.mkdtemp();sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from common import recommend,distance,write_json,read_json
from generate_demo import generate
class TestCore(unittest.TestCase):
    def row(self,id,bikes,forecast,active=True):return dict(station_id=id,bikes=bikes,docks=30-bikes,capacity=30,forecast=forecast,active=active,lat=40.7,lon=-73.9)
    def test_recommend(self):
        rows=[self.row('A',1,0),self.row('B',29,29),self.row('C',25,25)]
        r=recommend(rows);self.assertGreater(sum(x['bikes'] for x in r),0);self.assertTrue(all(x['to']=='A' for x in r));self.assertLessEqual(sum(x['bikes'] for x in r),29)
    def test_no_inactive(self):self.assertEqual(recommend([self.row('A',1,0,False),self.row('B',29,29)]),[])
    def test_no_overflow(self):
        rows=[self.row('A',1,0),self.row('D',2,0),self.row('B',20,20)]
        r=recommend(rows);self.assertLessEqual(sum(x['bikes'] for x in r),6)
    def test_distance(self):self.assertEqual(distance(self.row('A',1,0),self.row('B',2,0)),0)
    def test_json(self):write_json('test.json',{'mode':'demo'});self.assertEqual(read_json('test.json')['mode'],'demo')
    def test_generator(self):
        p=Path(os.environ['SMARTBIKE_ROOT'])/'trips.csv';n=generate(p,2);self.assertGreater(n,0)
        with p.open() as f: rows=list(csv.DictReader(f))
        self.assertEqual(len(rows),n);self.assertEqual(len({r['ride_id'] for r in rows}),n);self.assertTrue(all(r['ride_id'].startswith('SYN-') for r in rows))
if __name__=='__main__':unittest.main()
