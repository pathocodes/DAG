# layered-da-airflow-dags
A collection of Apache Airflow DAGs for orchestrating and automating data pipelines and workflows

## 1. Project Overview
This repository contains the production-grade SQL pipeline designed to transform raw Berlin spatial and categorical data into a comprehensive **Flat Feature Table**. This dataset is specifically engineered to serve as the primary input for downstream neighborhood clustering algorithms.

## 2. Technical Proposal & Methodology
The pipeline consists of two main analytical components:

### A. Proximity & Spatial Analysis (PostGIS)
* **Methodology:** Utilized `CROSS JOIN LATERAL` combined with the PostGIS KNN operator (`<->`) to calculate nearest-neighbor distances efficiently.
* **Projection:** All spatial data is projected to **SRID 25833** (UTM Zone 33N) to ensure distance measurements are accurate in meters.
* **Optimization:** By using Lateral Joins, we avoid the overhead of traditional window functions or heavy subqueries, ensuring scalable performance across Berlin's 138 neighborhoods.

### B. Categorical Audit & Accessibility Scoring
* **Weighted Metrics:** Introduced a weighted scoring system for accessibility:
    * **Full Accessibility:** 1.0 score.
    * **Partial/Assisted Accessibility:** 0.5 score.
* **Data Integrity:** Implemented custom patching for the Schlachtensee/Zehlendorf area to resolve missing join keys in the source data.

## 3. Engineering Standards (Idempotency)
To ensure the pipeline is robust and production-ready, all scripts follow the **Idempotency** principle:
* Every execution performs a `DROP TABLE IF EXISTS` followed by `CREATE TABLE AS`.
* This allows for automated re-runs without the risk of data duplication or schema conflicts.

## 4. Mapping Summary
| Feature Category | Source Table | Calculation Logic |
| :--- | :--- | :--- |
| **atm_count** | `berlin_source_data.atms` | Total count per neighborhood |
| **avg_dist_5_atm_m** | `berlin_source_data.atms` | KNN Average Distance (N=5) |
| **hospital_accessible_score** | `berlin_source_data.hospitals` | Weighted sum (Full=1.0, Partial=0.5) |
| **park_area_sq_m** | `berlin_source_data.parks` | Sum of area in square meters |
| **fire_station_dist** | `berlin_source_data.emergency_stations` | Nearest station distance (N=1) |
| **kindergarten_capacity** | `berlin_source_data.kindergartens` | Total sum of capacity per area |
