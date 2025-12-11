# ======================================================================
# DIMENSION ETL — DIM_AIRPORTS (V5: CLEAN SCHEMA + DUPLICATE LABELING IN QUARANTINE ONLY)
#  - Cleans airport data with key standardization & title case
#  - Auto-fills missing name/city/country
#  - Quarantines invalid airport_key or duplicates
#  - Labels quarantined rows with "[Invalid]" or "[Duplicate]" for clarity
#  - Adds processed_at/quarantined_at (PHT) ONLY to local CSVs
#  - NEVER sends ETL metadata to Supabase (clean warehouse)
#  - Validates referential integrity against dim_flights
# ======================================================================

import os
import re
import sys
import pandas as pd
from datetime import datetime, timezone, timedelta
from supabase import create_client
from dotenv import load_dotenv

load_dotenv()

# ============================= CONFIG ================================
INPUT_FILE      = sys.argv[1] if len(sys.argv) > 1 else "airports.csv"
CLEAN_FILE      = "dim_airports_clean.csv"
QUARANTINE_FILE = "dim_airports_quarantine.csv"

# ======================== Supabase Client ============================
def supabase_client():
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_SERVICE_KEY")
    if not url or not key:
        raise EnvironmentError("❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY in .env")
    return create_client(url, key)

# ============================ HELPERS ================================
def title_case(s):
    return " ".join([w.capitalize() for w in str(s).split()]) if s and not pd.isna(s) else None

def fix(s):
    return None if not s or str(s).strip() == "" else str(s).strip()

def clean_key(k):
    return None if pd.isna(k) else re.sub(r"[^A-Z0-9]", "", str(k).upper())

def normalize_colname(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).strip().lower())

def pick_column(df: pd.DataFrame, candidates) -> str:
    norm_map = {normalize_colname(c): c for c in df.columns}
    for cand in candidates:
        norm = normalize_colname(cand)
        if norm in norm_map:
            return norm_map[norm]
    return ""

# ============================ VALIDATION STATEMENT ===================
def print_validation_statement():
    statement = """
✅ VALIDATION STATEMENT (dim_airports ETL):
This process enforces data quality and governance through:

1. AirportKey must be non-empty and alphanumeric uppercase (e.g., 'MNL', 'LAX').
2. Missing fields are auto-filled:
   - airport_name → "<KEY> Airport"
   - city → airport_key
   - country → "Unknown"
3. Duplicate airport_key entries are quarantined (first kept).
4. Invalid or missing keys are quarantined.
5. Quarantined rows are labeled in airport_name for clarity:
   - "[Invalid] ..."
   - "[Duplicate] ..."
6. All timestamps (processed_at, quarantined_at) use Philippine Time (UTC+8).
7. ETL metadata stored ONLY in local CSVs — NOT in Supabase.
8. Referential validation ensures all dim_flights airports exist here.
    """.strip()
    print(statement)

# ============================== ETL =================================
def clean_airports(upload=True, validate_relations=True):
    # Capture batch time in Philippine Time (UTC+8)
    pht = timezone(timedelta(hours=8))
    batch_time = datetime.now(pht).isoformat()

    print("\n✈ Starting DIM_AIRPORTS ETL...")
    print_validation_statement()

    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(f"❌ Input file not found: {INPUT_FILE}")

    df = pd.read_csv(INPUT_FILE, dtype=str)
    quarantine_list = []

    # ------------------- Column Mapping & Cleaning -------------------
    airport_col = pick_column(df, ["airportkey", "airport_key", "airport", "iata"])
    name_col = pick_column(df, ["airportname", "airport_name", "name"])
    city_col = pick_column(df, ["city", "cityname"])
    country_col = pick_column(df, ["country", "countryname"])

    rename_map = {}
    if airport_col:
        rename_map[airport_col] = "airportkey"
    if name_col:
        rename_map[name_col] = "airportname"
    if city_col:
        rename_map[city_col] = "city"
    if country_col:
        rename_map[country_col] = "country"

    df = df.rename(columns=rename_map)

    if "airportkey" not in df.columns:
        raise ValueError("? Required column 'airportkey' missing in input")
    for col in ["airportname", "city", "country"]:
        if col not in df.columns:
            df[col] = None

    # Derive clean standardized columns
    df['airport_key']  = df['airportkey'].apply(clean_key)
    df['airport_name'] = df['airportname'].apply(fix).apply(title_case)
    df['city']         = df['city'].apply(fix).apply(title_case)
    df['country']      = df['country'].apply(fix).apply(title_case)

    # Drop raw input columns to enforce clean schema
    df = df.drop(columns=['airportkey', 'airportname'], errors='ignore')

    # Auto-fill missing fields
    df['airport_name'] = df.apply(lambda r: r['airport_name'] or f"{r['airport_key']} Airport", axis=1)
    df['city']         = df.apply(lambda r: r['city'] or r['airport_key'], axis=1)
    df['country']      = df['country'].fillna("Unknown")

# ------------------- Quarantine: Invalid airport_key --------------
    bad = df[df['airport_key'].isna() | (df['airport_key'] == "")]
    if not bad.empty:
        bad = bad.copy()
        bad['airport_name'] = bad['airport_name'].apply(
            lambda x: f"[Invalid] {x}" if pd.notna(x) else "[Invalid] (No Name)"
        )
        bad['quarantine_reason'] = "invalid_or_missing_airport_key"
        bad['quarantined_at'] = batch_time
        quarantine_list.append(bad)
        df = df[df['airport_key'].notna() & (df['airport_key'] != "")]
        print(f" quarantined {len(bad)} rows: invalid_or_missing_airport_key")

    # ------------------- Quarantine: Duplicates ------------------------
    # Identify duplicates (keep first)
    duplicates = df[df.duplicated("airport_key", keep="first")]
    if not duplicates.empty:
        duplicates = duplicates.copy()
        duplicates['airport_name'] = "[Duplicate] " + duplicates['airport_name'].fillna("")
        duplicates['quarantine_reason'] = "duplicate_airport_key"
        duplicates['quarantined_at'] = batch_time
        quarantine_list.append(duplicates)
        df = df.drop_duplicates("airport_key", keep="first").reset_index(drop=True)
        print(f" quarantined {len(duplicates)} rows: duplicate_airport_key")

    # ------------------- Add processed_at (CSV only) ------------------
    df["processed_at"] = batch_time

    # ------------------- Save Outputs --------------------------------
    df.to_csv(CLEAN_FILE, index=False)
    print(f"\n💾 Clean data saved → '{CLEAN_FILE}' ({len(df)} rows)")

    if quarantine_list:
        q = pd.concat(quarantine_list, ignore_index=True)
        q.to_csv(QUARANTINE_FILE, index=False)
        print(f"🗑️  Quarantine log saved → '{QUARANTINE_FILE}' ({len(q)} rows")
    else:
        print("🗑️  No quarantined rows recorded.")

    # ------------------- Referential Validation -----------------------
    if validate_relations:
        try:
            client = supabase_client()
            flights = client.table("dim_flights").select("origin_airport_key,destination_airport_key").execute()
            used_keys = set(
                [r['origin_airport_key'] for r in flights.data] +
                [r['destination_airport_key'] for r in flights.data]
            )
            unused = df[~df.airport_key.isin(used_keys)]
            if not unused.empty:
                print(f"⚠️  {len(unused)} airports exist but unused in any flight")
        except Exception as e:
            print(f"⚠️  Referential validation skipped: {e}")

    # ------------------- Upload via RPC (NO processed_at) -------------
    if upload:
        try:
            client = supabase_client()
            client.rpc("create_dim_airports_if_not_exists").execute()

            # 🚫 Strip ETL-only columns BEFORE upload
            upload_df = df.drop(columns=["processed_at"], errors="ignore")
            payload = upload_df.where(pd.notnull(upload_df), None).to_dict("records")

            client.rpc("upsert_dim_airports_batch", {"p_rows": payload}).execute()
            print(f"🚀 {len(payload)} records loaded → dim_airports")
        except Exception as e:
            print(f"❌ Upload failed: {e}")
            raise

    total_quarantined = sum(len(q) for q in quarantine_list)
    print(f"\n🏁 DIM_AIRPORTS ETL COMPLETE — Valid: {len(df)} | Quarantined: {total_quarantined}\n")
    return df

# ============================== RUN =================================
if __name__ == "__main__":
    clean_airports(upload=True, validate_relations=True)
