# Unified POI Data Pipeline

## Overview
This data pipeline consolidates Point of Interest (POI) data from multiple source tables in the berlin_source_data schema into a single, unified database table. It validates data quality, combines information from different layers (bus stops, galleries, markets, etc.), and enriches the data with geographic relationships.

## What This Pipeline Does

### High-Level Process
1. **Validates** all source tables to ensure they meet quality standards
2. **Excludes** any tables that don't meet the requirements and creates a table to show excluded tables
3. **Combines** valid tables into a single unified table
4. **Enriches** the data by calculating nearest POIs for certain categories
5. **Logs** which tables have been processed

---

## Detailed Step-by-Step Breakdown

### Step 1: Create Exclusion Table (`create_exclude_table`)

**Purpose:** Check all source tables for data quality issues and create a log of any tables that don't meet standards.

**What it does:**
- Creates a table called `excluded_tables_log` to track problematic tables
- Validates each source table against expected standards:
  - **Required columns:** id, name, district_id, district, latitude, longitude, neighborhood_id, neighborhood, geometry
  - **Data types:** Ensures columns have correct data types (e.g., latitude/longitude are numeric)
  - **Null constraints:** Checks that id and district_id cannot be null
  - **Primary key:** Verifies that 'id' column is the primary key
  - **Foreign key:** Ensures district_id has a foreign key relationship
- Any table that fails validation is logged with the specific reason why it failed
- These excluded tables will not be processed in the next steps

**Output:** A log table showing which tables were excluded and why

---

### Step 2: Create Unified Tables (`create_unified_processed_tables`)

**Purpose:** Set up the destination table structure where all valid POI data will be stored.

**What it does:**
- Drops existing tables if they exist (fresh start each run)
- Creates `unified_pois` table with these columns:
  - `poi_id`: Unique identifier for each point of interest - joins 4 letters of table name to existing id
  - `name`: Name of the location
  - `layer`: Type of POI (e.g., "bus_stops", "galleries") - uses table name
  - `district_id` & `district`: Administrative district information
  - `neighborhood_id` & `neighborhood`: Neighborhood information
  - `latitude` & `longitude`: Geographic coordinates
  - `geometry`: Spatial geometry data for mapping
  - `attributes`: All other extra information stored as JSON
  - `nearest_pois`: Calculated nearest POIs stored as JSON
- Creates `processed_tables_log` to track which source tables have been successfully processed

**Output:** Two empty tables ready to receive data

---

### Step 3: Insert Data from Valid Tables (`insert_new_tables`)

**Purpose:** Take all validated source tables and combine them into the unified table, with added geographic enrichment.

**What it does:**

1. **Identifies valid tables** to process:
   - From the `berlin_source_data` schema
   - Excludes district and neighborhood reference tables
   - Skips any tables in the exclusion log

2. **Transforms and combines data:**
   - Creates a unique `poi_id` by combining table name prefix with the original id
   - Labels each record with its source `layer` (table name)
   - Standardizes all geographic data to the same coordinate system (SRID 4326)
   - Packages extra columns into a JSON `attributes` field

3. **Calculates nearest POIs** (special feature for long_term_listings):
   - For each long-term rental listing, finds the nearest POI from each other layer
   - Stores distance and address information
   - Example: For an apartment listing, it calculates the nearest bus stop, gallery, market, etc.
   - This helps answer questions like "What amenities are near this rental?"

4. **Inserts all data** into `unified_pois`

5. **Logs completion** by recording each processed table name and timestamp

**Output:** A fully populated unified table with all POI data and geographic relationships

---

## What is Apache Airflow?

**Airflow** is a workflow automation tool. Think of it as a scheduler and organizer for data tasks.

### Key Concepts:

- **DAG (Directed Acyclic Graph)**: A workflow definition that describes the sequence of tasks
  - "Directed" = tasks flow in a specific direction
  - "Acyclic" = no circular loops
  - "Graph" = visual representation of task dependencies

- **Task**: A single unit of work (in this case, each Python function is a task)

- **Operator**: The type of task (we use `PythonOperator` to run Python functions)

- **Dependencies**: The `>>` arrows define the order tasks must run in

---

## Pipeline Flow Diagram
```
START
  ↓
Create Exclusion Table
  ↓
Create Unified & Processed Tables
  ↓
Insert New Data
  ↓
END
```

Each step must complete successfully before the next one begins.

---

## Database Schema

### Source Tables (berlin_source_data schema)
Individual tables for each POI type: bus_stops, galleries, food_markets, etc.

**Expected structure:**
- id (primary key)
- name
- district_id (foreign key)
- district
- neighborhood_id
- neighborhood
- latitude
- longitude
- geometry
- [other custom attributes...]

### Output Tables (public schema to be changed at later stage to a new schema)

#### unified_pois
The main output table containing all POI data

#### excluded_tables_log
Tracks tables that failed validation
- table_name
- reason
- exclusion_date

#### processed_tables_log
Tracks successfully processed tables
- table_name
- processed_date

---

## Configuration

The pipeline connects to a PostgreSQL database using credentials stored in `DB_CONFIG`:
- Database host, port, username, password
- Source schema: `berlin_source_data`
- Target schema: `public`

---

## Running the Pipeline

This DAG is configured to run weekly (`schedule="@weekly"`). It can be triggered manually through the Airflow UI or will run automatically on the scheduled date.

**Schedule:** One-time execution (manual re-runs possible)  
**Start Date:** November 1, 2025
**Tags:** berlin, union, postgres

---

## Error Handling & Monitoring

- If any task fails, the pipeline stops and subsequent tasks won't run
- Check the Airflow UI for task logs to diagnose issues
- The exclusion log shows which source tables had problems
- The processed log shows which tables were successfully integrated

---

## Future Improvements

Potential enhancements:
- Add retry logic for transient failures
- Add data quality checks on the unified table
- Create summary statistics after processing
- Add email notifications on success/failure

---

## Questions?

For technical questions about this pipeline, refer to:
- The Python code in the DAG file
- Airflow documentation: https://airflow.apache.org/
- PostgreSQL/PostGIS documentation for spatial queries
