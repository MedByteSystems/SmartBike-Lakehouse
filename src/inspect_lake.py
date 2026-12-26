from sparkutil import session,load
s=session('SmartBike inspect')
try:
    for t in ['bronze/trips','silver/trips','gold/cube','gold/profiles','bronze/station_cdc','silver/station_snapshots','gold/station_decisions','gold/transfers']:
        print('\nTABLE',t)
        try:
            d=load(s,t);print(d.count(),'rows');d.show(3,truncate=55)
        except Exception as e:print('UNAVAILABLE:',str(e)[:400])
finally:s.stop()
