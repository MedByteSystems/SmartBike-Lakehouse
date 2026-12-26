from common import write_json,MODE
CATALOG=[
('bronze/trips','Citi Bike CSV / générateur','ride_id, timestamps, station IDs, données brutes','restreint','30 jours en démo; à valider pour réel'),
('bronze/station_cdc','MySQL → Debezium → Kafka','topic, partition, offset, raw_key, raw_value','restreint','7 jours Kafka; nettoyage Delta à planifier'),
('silver/trips','bronze/trips + GE','ride_id, stations, dates, durée','analyste','durée du projet'),
('silver/station_snapshots','bronze/station_cdc + GE','snapshot_id, station, bikes, docks, timestamp','analyste','durée du projet'),
('gold/cube','silver/trips + Spark SQL CUBE','station_id, day, level, departures, arrivals, net','métier','durée du projet'),
('gold/features_train','silver/trips + features train','station, day, slot, historiques, label','data scientist','durée du projet'),
('gold/evaluation','MLlib sur test temporel','station, day, label, prediction, baseline','data scientist','durée du projet'),
('gold/profiles','MLlib / station × slot × weekend','station_id, slot, weekend, net_prediction','analyste','version du modèle'),
('gold/station_decisions','silver/station_snapshots + gold/profiles','station_id, bikes, forecast, risk, age','métier','état courant'),
('gold/transfers','gold/station_decisions + heuristique','from_station, to_station, bikes, km','métier','état courant'),
('quarantine/*','contrôles qualité','lignes non conformes','restreint','à purger après examen')]
if __name__=='__main__':write_json('catalog.json',[dict(table=t,source=s,schema=c,role=r,retention=p,owner='SmartBike binôme',mode=MODE) for t,s,c,r,p in CATALOG])
