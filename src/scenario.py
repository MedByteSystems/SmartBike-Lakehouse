import sys
from common import MODE,write_json
if MODE!='demo':raise SystemExit('Scenario only works in synthetic demo mode')
write_json('scenario.json',{'enabled':len(sys.argv)<2 or sys.argv[1]=='on'});print('Scenario changed; wait for the next collection and Gold publish.')
