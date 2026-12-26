"""Download official archive; supports files already downloaded by user."""
import argparse, shutil, urllib.request, zipfile
from pathlib import Path
BASE='https://s3.amazonaws.com/tripdata/'
ROOT=Path(__file__).resolve().parents[1]
def extract(z,dest):
    with zipfile.ZipFile(z) as f:
        members=[m for m in f.namelist() if m.lower().endswith('.csv') and not m.startswith('__MACOSX')]
        if not members: raise ValueError('No CSV in archive')
        for m in members:
            target=dest/Path(m).name
            with f.open(m) as src,target.open('wb') as dst: shutil.copyfileobj(src,dst)
            print(target)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--month',default='202401');p.add_argument('--archive');a=p.parse_args(); dest=ROOT/'data/real';dest.mkdir(parents=True,exist_ok=True)
    if a.archive: extract(Path(a.archive),dest)
    else:
        errors=[]
        for name in [f'{a.month}-citibike-tripdata.zip',f'{a.month}-citibike-tripdata.csv.zip']:
            try:
                z=dest/name; urllib.request.urlretrieve(BASE+name,z);extract(z,dest);break
            except Exception as e: errors.append(str(e)); z.unlink(missing_ok=True)
        else: raise SystemExit('Download failed: '+str(errors)+'\nDownload from https://citibikenyc.com/system-data and extract CSV into data/real')
