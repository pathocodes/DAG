--Idempotency & Schema Design
DROP TABLE IF EXISTS berlin_analytics.neighborhood_distances;
CREATE TABLE berlin_analytics.neighborhood_distances AS

WITH neighborhood_centroids AS (
    SELECT
        LPAD(neighborhood_id::text, 4, '0') AS neighborhood_id,
        neighborhood,
        district,
        ST_Transform(ST_SetSRID(ST_Centroid(ST_GeomFromWKB(decode(geometry, 'hex'))), 4326), 25833) AS centroid_geom
    FROM berlin_source_data.neighborhoods n 
    WHERE geometry IS NOT NULL 
),

all_points AS (
    SELECT 'atm' as cat, ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) as geom FROM berlin_source_data.atms WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'bakeries', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.bakeries WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'banks', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.banks WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'bus_stops', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.bus_stops WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'dental_offices', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.dental_offices WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'doctors', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.doctors WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'hospitals', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.hospitals WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'kindergartens', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.kindergartens WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'parks', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.parks WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'pharmacies', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.pharmacies WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'playgrounds', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.playgrounds WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'schools', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.schools WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'spaetis', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.spaetis WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'supermarkets', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.supermarkets WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'tram_stops', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.tram_stops WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'transport_stations', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.transport_stations WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'emergency_stations', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.emergency_stations WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'fire_stations', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.emergency_stations WHERE geometry ~* '^POINT' AND LOWER(COALESCE(station_type, '')) = 'fire'
    UNION ALL
    SELECT 'police_stations', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.emergency_stations WHERE geometry ~* '^POINT' AND LOWER(COALESCE(station_type, '')) = 'police'
    UNION ALL
    SELECT 'food_markets', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.food_markets WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'gas_stations', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.gas_stations WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'gas_stations_electric', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.gas_stations WHERE geometry ~* '^POINT' AND LOWER(COALESCE(fuel_electricity, '')) = 'yes'
    UNION ALL
    SELECT 'government_offices', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.government_offices WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'libraries', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.libraries WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'malls', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.malls WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'petstores', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.petstores WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'pools', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.pools WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'recycling_points', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.recycling_points WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'transport_station_entrances', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.transport_station_entrances WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'veterinary_clinics', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.veterinary_clinics WHERE geometry ~* '^POINT'
    UNION ALL
    SELECT 'vocational_schools', ST_Transform(ST_SetSRID(ST_GeomFromText(geometry), 4326), 25833) FROM berlin_source_data.vocational_schools WHERE geometry ~* '^POINT'
),

-- DISTANCE with CTE

atm_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'atm' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
bakery_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'bakeries' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
bank_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'banks' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
bus_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'bus_stops' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
dental_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'dental_offices' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
doctor_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'doctors' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
hospital_dist AS ( SELECT n.neighborhood_id, p.dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT ST_Distance(n.centroid_geom, geom) as dist FROM all_points WHERE cat = 'hospitals' ORDER BY n.centroid_geom <-> geom LIMIT 1) p ),
kinder_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'kindergartens' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
park_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'parks' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
pharmacy_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'pharmacies' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
play_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'playgrounds' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
school_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'schools' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
spaeti_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'spaetis' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
market_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'supermarkets' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
tram_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'tram_stops' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
trans_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'transport_stations' ORDER BY n.centroid_geom <-> geom LIMIT 5) s) p ),
emerg_dist AS ( SELECT n.neighborhood_id, p.dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT ST_Distance(n.centroid_geom, geom) as dist FROM all_points WHERE cat = 'emergency_stations' ORDER BY n.centroid_geom <-> geom LIMIT 1) p ),
fire_dist AS ( SELECT n.neighborhood_id, p.dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT ST_Distance(n.centroid_geom, geom) as dist FROM all_points WHERE cat = 'fire_stations' ORDER BY n.centroid_geom <-> geom LIMIT 1) p ),
police_dist AS ( SELECT n.neighborhood_id, p.dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT ST_Distance(n.centroid_geom, geom) as dist FROM all_points WHERE cat = 'police_stations' ORDER BY n.centroid_geom <-> geom LIMIT 1) p ),
food_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'food_markets' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
gas_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'gas_stations' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
elec_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'gas_stations_electric' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
govt_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'government_offices' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
lib_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'libraries' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
mall_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'malls' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
pet_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'petstores' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
pool_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'pools' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
recyc_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'recycling_points' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
entran_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'transport_station_entrances' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
vet_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'veterinary_clinics' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p ),
voca_dist AS ( SELECT n.neighborhood_id, p.avg_dist FROM neighborhood_centroids n CROSS JOIN LATERAL (SELECT AVG(d) as avg_dist FROM (SELECT ST_Distance(n.centroid_geom, geom) as d FROM all_points WHERE cat = 'vocational_schools' ORDER BY n.centroid_geom <-> geom LIMIT 3) s) p )

--FINAL 
SELECT
    n.neighborhood_id, n.neighborhood, n.district,
    ROUND(ad.avg_dist::numeric, 2) AS avg_dist_5_atm_m,
    ROUND(bd.avg_dist::numeric, 2) AS avg_dist_5_bakery_m,
    ROUND(bad.avg_dist::numeric, 2) AS avg_dist_3_bank_m,
    ROUND(bsd.avg_dist::numeric, 2) AS avg_dist_5_bus_stop_m,
    ROUND(dod.avg_dist::numeric, 2) AS avg_dist_3_dental_office_m,
    ROUND(dd.avg_dist::numeric, 2) AS avg_dist_3_doctor_m,
    ROUND(hd.dist::numeric, 2) AS dist_1_hospital_m,
    ROUND(kd.avg_dist::numeric, 2) AS avg_dist_3_kindergarten_m,
    ROUND(pkd.avg_dist::numeric, 2) AS avg_dist_3_park_m,
    ROUND(pd.avg_dist::numeric, 2) AS avg_dist_5_pharmacy_m,
    ROUND(pgd.avg_dist::numeric, 2) AS avg_dist_3_playground_m,
    ROUND(scd.avg_dist::numeric, 2) AS avg_dist_3_school_m,
    ROUND(spd.avg_dist::numeric, 2) AS avg_dist_5_spaetis_m,
    ROUND(sd.avg_dist::numeric, 2) AS avg_dist_5_supermarket_m,
    ROUND(trd.avg_dist::numeric, 2) AS avg_dist_5_tram_stop_m,
    ROUND(tsd.avg_dist::numeric, 2) AS avg_dist_5_transport_station_m,
    ROUND(esd.dist::numeric, 2) AS dist_1_emergency_station_m,
    ROUND(fsd.dist::numeric, 2) AS dist_1_fire_station_m,
    ROUND(psd.dist::numeric, 2) AS dist_1_police_station_m,
    ROUND(fmd.avg_dist::numeric, 2) AS avg_dist_3_food_market_m,
    ROUND(gsd.avg_dist::numeric, 2) AS avg_dist_3_gas_station_m,
    ROUND(gsed.avg_dist::numeric, 2) AS avg_dist_3_gas_station_electric_m,
    ROUND(god.avg_dist::numeric, 2) AS avg_dist_3_government_office_m,
    ROUND(ld.avg_dist::numeric, 2) AS avg_dist_3_library_m,
    ROUND(md.avg_dist::numeric, 2) AS avg_dist_3_mall_m,
    ROUND(ped.avg_dist::numeric, 2) AS avg_dist_3_petstore_m,
    ROUND(pld.avg_dist::numeric, 2) AS avg_dist_3_pool_m,
    ROUND(rpd.avg_dist::numeric, 2) AS avg_dist_3_recycling_point_m,
    ROUND(tsed.avg_dist::numeric, 2) AS avg_dist_3_transport_station_entrance_m,
    ROUND(vcd.avg_dist::numeric, 2) AS avg_dist_3_veterinary_clinic_m,
    ROUND(vsd.avg_dist::numeric, 2) AS avg_dist_3_vocational_school_m
FROM neighborhood_centroids n
LEFT JOIN atm_dist ad ON n.neighborhood_id = ad.neighborhood_id
LEFT JOIN bakery_dist bd ON n.neighborhood_id = bd.neighborhood_id
LEFT JOIN bank_dist bad ON n.neighborhood_id = bad.neighborhood_id
LEFT JOIN bus_dist bsd ON n.neighborhood_id = bsd.neighborhood_id
LEFT JOIN dental_dist dod ON n.neighborhood_id = dod.neighborhood_id
LEFT JOIN doctor_dist dd ON n.neighborhood_id = dd.neighborhood_id
LEFT JOIN hospital_dist hd ON n.neighborhood_id = hd.neighborhood_id
LEFT JOIN kinder_dist kd ON n.neighborhood_id = kd.neighborhood_id
LEFT JOIN park_dist pkd ON n.neighborhood_id = pkd.neighborhood_id
LEFT JOIN pharmacy_dist pd ON n.neighborhood_id = pd.neighborhood_id
LEFT JOIN play_dist pgd ON n.neighborhood_id = pgd.neighborhood_id
LEFT JOIN school_dist scd ON n.neighborhood_id = scd.neighborhood_id
LEFT JOIN spaeti_dist spd ON n.neighborhood_id = spd.neighborhood_id
LEFT JOIN market_dist sd ON n.neighborhood_id = sd.neighborhood_id
LEFT JOIN tram_dist trd ON n.neighborhood_id = trd.neighborhood_id
LEFT JOIN trans_dist tsd ON n.neighborhood_id = tsd.neighborhood_id
LEFT JOIN emerg_dist esd ON n.neighborhood_id = esd.neighborhood_id
LEFT JOIN fire_dist fsd ON n.neighborhood_id = fsd.neighborhood_id
LEFT JOIN police_dist psd ON n.neighborhood_id = psd.neighborhood_id
LEFT JOIN food_dist fmd ON n.neighborhood_id = fmd.neighborhood_id
LEFT JOIN gas_dist gsd ON n.neighborhood_id = gsd.neighborhood_id
LEFT JOIN elec_dist gsed ON n.neighborhood_id = gsed.neighborhood_id
LEFT JOIN govt_dist god ON n.neighborhood_id = god.neighborhood_id
LEFT JOIN lib_dist ld ON n.neighborhood_id = ld.neighborhood_id
LEFT JOIN mall_dist md ON n.neighborhood_id = md.neighborhood_id
LEFT JOIN pet_dist ped ON n.neighborhood_id = ped.neighborhood_id
LEFT JOIN pool_dist pld ON n.neighborhood_id = pld.neighborhood_id
LEFT JOIN recyc_dist rpd ON n.neighborhood_id = rpd.neighborhood_id
LEFT JOIN entran_dist tsed ON n.neighborhood_id = tsed.neighborhood_id
LEFT JOIN vet_dist vcd ON n.neighborhood_id = vcd.neighborhood_id
LEFT JOIN voca_dist vsd ON n.neighborhood_id = vsd.neighborhood_id
ORDER BY n.neighborhood_id;
