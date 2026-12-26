import streamlit as st, pandas as pd, time
from common import MODE,read_json
st.set_page_config(page_title='SmartBike Analytics',page_icon='🚲',layout='wide')
st.title('SmartBike Analytics');st.caption('Projet académique en binôme · Prévision et rééquilibrage des stations')
if MODE=='demo':st.warning('MODE DÉMONSTRATION — trajets et stations synthétiques. Aucun résultat Citi Bike réel.')
else:st.info('MODE RÉEL — historique Citi Bike et flux GBFS. La couverture dépend des identifiants et de la période.')
@st.fragment(run_every='5s')
def main():
    d=read_json('decision.json');m=read_json('ml_metrics.json');q=read_json('quality_batch.json');c=read_json('collector.json',{});liveq=read_json('quality_live.json');manifest=read_json('input_manifest.json',{})
    tabs=st.tabs(['Pilotage des stations','Historique & OLAP','Machine learning','Qualité & catalogue'])
    with tabs[0]:
        if not d:st.info('Démarrez le DAG smartbike_end_to_end dans Airflow. Le dashboard attend la première publication Gold.');st.json(c)
        else:
            frame=pd.DataFrame(d['rows']);age=int(time.time()-d['generated_at']);st.caption(f'Publication Gold il y a {age}s • micro-lot {d["batch_id"]}')
            if age>180:st.error('Données obsolètes : ne pas utiliser les recommandations avant actualisation.')
            if c.get('error'):st.error(c['error'])
            risk=frame.risk.isin(['RUPTURE','SATURATION']);cols=st.columns(4)
            for col,l,v in zip(cols,['Stations','Vélos disponibles','Stations à risque','Couverture ML'],[len(frame),int(frame.bikes.sum()),int(risk.sum()),f'{frame.forecast.notna().mean()*100:.0f}%']):col.metric(l,v)
            only=st.checkbox('Afficher uniquement les stations à risque',key='risk_only');f=frame[risk] if only else frame
            st.dataframe(f[['station_id','name','bikes','docks','forecast','risk','age_seconds']],use_container_width=True,hide_index=True)
            chart=f[['station_id','bikes','forecast']].set_index('station_id').head(25);st.bar_chart(chart)
            st.subheader('Décisions recommandées — transferts');st.caption('Heuristique, sous réserve de validation humaine. Distance à vol d’oiseau, non tournée optimisée.')
            if age<=180 and d['transfers']:st.dataframe(pd.DataFrame(d['transfers']),use_container_width=True,hide_index=True)
            elif age<=180:st.info('Aucun transfert faisable proposé dans ce micro-lot.')
    with tabs[1]:
        daily=read_json('daily.json',[])
        if daily:st.line_chart(pd.DataFrame(daily).set_index('day')[['departures','arrivals']]);st.dataframe(pd.DataFrame(daily),hide_index=True)
        else:st.info('Cube en attente.')
    with tabs[2]:
        if m:
            a,b,c1=st.columns(3);a.metric('MAE (vélos)',f'{m["mae"]:.2f}');b.metric('RMSE',f'{m["rmse"]:.2f}');c1.metric('MAE référence',f'{m["baseline_mae"]:.2f}');st.json(m)
            st.caption('Mesures sur la période de test chronologique. Prédiction du solde des trajets, non d’une panne observée.')
        else:st.info('Aucun modèle entraîné. Aucune métrique inventée.')
    with tabs[3]:
        st.write('Inventaire des entrées');st.json(manifest)
        st.write('Contrôles GE batch');st.json(q or {})
        st.write('Contrôles GE streaming');st.json(liveq or {})
        st.write('Catalogue et lignage');st.dataframe(pd.DataFrame(read_json('catalog.json',[])),hide_index=True,use_container_width=True)
main()
