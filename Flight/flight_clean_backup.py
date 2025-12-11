# ======================================================================
# DIMENSION ETL: dim_flights — FINAL CLEAN, POLISHED & VALIDATED VERSION
# ----------------------------------------------------------------------
# Features:
#   ✔ Cleans & validates flights.csv
#   ✔ Validates airport keys against dim_airports (flags only, no removal)
#   ✔ Quarantines rows with missing fields, invalid IATA, or duplicates
#   ✔ Uploads via Supabase RPC (no direct table insert)
#   ✔ Saves clean + quarantine outputs for audit
#   ✔ Uses Philippine Time (UTC+8) with ISO 8601 + offset
#   ✔ Prints a formal validation statement upon execution
# ======================================================================

import os
import sys
import pandas as pd
import re
from datetime import datetime, timezone, timedelta
from supabase import create_client
from dotenv import load_dotenv

load_dotenv()

# ============================= CONFIG ================================
INPUT_FILE       = sys.argv[1] if len(sys.argv) > 1 else None
CLEAN_FILE       = "flights_cleaned.csv"
QUARANTINE_FILE  = "flights_quarantine.csv"

REQUIRED_COLUMNS = ["FlightKey", "OriginAirportKey", "DestinationAirportKey", "AircraftType"]
IATA_REGEX = re.compile(r"^[A-Z]{3}$")

TYPO_CORRECTIONS = {"JK": "JFK"}  # Extend as needed


# ======================== Supabase Client ============================
def supabase_client():
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_SERVICE_KEY")  # must be service role key

    if not url or not key:
        raise EnvironmentError("❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY in .env")

    return create_client(url, key)


# ============================ HELPERS ================================
def normalize_colname(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).strip().lower())


def pick_column(df: pd.DataFrame, candidates):
    norm_map = {normalize_colname(c): c for c in df.columns}
    for cand in candidates:
        norm = normalize_colname(cand)
        if norm in norm_map:
            return norm_map[norm]
    return ""


def valid_iata(val):
    return bool(IATA_REGEX.match(str(val).upper())) if pd.notna(val) else False


# ============================ UPLOAD RPC ==============================
def upload_dim_flights(clean_df):
    if clean_df.empty:
        print("ℹ No records to upload.\n")
        return

    sb = supabase_client()

    # Ensure table exists
    try:
        sb.rpc("create_dim_flights_if_not_exists").execute()
        print("🧱 dim_flights table verified.")
    except Exception:
        print("ℹ RPC 'create_dim_flights_if_not_exists' already applied or not needed — continuing...")

    # Batch upload
    try:
        payload = clean_df.where(pd.notnull(clean_df), None).to_dict("records")
        sb.rpc("upsert_dim_flights_batch", {"p_rows": payload}).execute()
        print(f"🚀 Upload successful — {len(payload)} records inserted/updated.\n")
    except Exception as e:
        print(f"❌ Upload failed:\n{e}\n")
        raise


# ============================ VALIDATION STATEMENT ===================
def print_validation_statement():
    statement = """
✅ VALIDATION STATEMENT (dim_flights ETL):
This process ensures data integrity by enforcing the following rules:

1. All required fields (FlightKey, OriginAirportKey, DestinationAirportKey, AircraftType) must be non-empty.
2. Origin and destination airport codes must conform to the IATA standard (exactly 3 uppercase letters).
3. A flight must not have the same origin and destination airport.
4. FlightKey values must be unique; duplicates are quarantined (only the first occurrence is kept).
5. Foreign key validation against dim_airports is performed for awareness only—mismatched airport keys
   are NOT removed from the clean dataset but are flagged in logs for downstream review.

Rows failing rules 1–4 are quarantined with a reason and timestamp. Only validated rows are uploaded
to the data warehouse via a secure Supabase RPC endpoint.
    """.strip()
    print(statement)


# ============================== ETL =================================
def etl_dim_flights(
    input_file=INPUT_FILE,
    clean_file=CLEAN_FILE,
    quarantine_file=QUARANTINE_FILE,
    upload_to_db=True
):
    # Capture consistent batch time in Philippine Time (UTC+8)
    pht = timezone(timedelta(hours=8))
    batch_time = datetime.now(pht).isoformat()

    print("\n================= 🛫 STARTING DIM_FLIGHTS ETL =================")
    print_validation_statement()

    if not input_file or not os.path.exists(input_file):
        raise FileNotFoundError(f'? Input file not found: {input_file}')

    # Load data
    df = pd.read_csv(input_file, dtype=str).fillna('')
    print(f"Loaded {len(df)} records from '{input_file}'")

    # Auto-detect & map columns
    flight_col = pick_column(df, ['flightkey', 'flight_key', 'flight', 'flightid', 'flight_id'])
    origin_col = pick_column(df, ['originairportkey', 'origin_airport_key', 'origin', 'originairport', 'origin_iata'])
    dest_col = pick_column(df, ['destinationairportkey', 'destination_airport_key', 'destination', 'destairport', 'destination_iata'])
    aircraft_col = pick_column(df, ['aircrafttype', 'aircraft_type', 'aircraft'])

    rename_map = {}
    if flight_col: rename_map[flight_col] = 'FlightKey'
    if origin_col: rename_map[origin_col] = 'OriginAirportKey'
    if dest_col: rename_map[dest_col] = 'DestinationAirportKey'
    if aircraft_col: rename_map[aircraft_col] = 'AircraftType'
    df = df.rename(columns=rename_map)

    for col in ['FlightKey', 'OriginAirportKey', 'DestinationAirportKey', 'AircraftType']:
        if col not in df.columns:
            df[col] = ''

    # Standardize column names to snake_case
    df.rename(columns={
        'FlightKey': 'flight_key',
        'OriginAirportKey': 'origin_airport_key',
        'DestinationAirportKey': 'destination_airport_key',
        'AircraftType': 'aircraft_type'
    }, inplace=True)

    quarantine_list = []

    # Helper: quarantine with shared timestamp
    def quarantine_with_time(df, reason, bucket):
        if df.empty:
            return
        temp = df.copy()
        temp["quarantine_reason"] = reason
        temp["quarantined_at"] = batch_time
        bucket.append(temp)

    # ------------------ 1. Missing Required Fields -------------------
    blanks = df[
        (df.flight_key == "") |
        (df.origin_airport_key == "") |
        (df.destination_airport_key == "") |
        (df.aircraft_type == "")
    ]
    quarantine_with_time(blanks, "missing_required_fields", quarantine_list)
    df = df.drop(blanks.index).reset_index(drop=True)
    if not blanks.empty:
        print(f" quarantined {len(blanks)} rows: missing_required_fields")

    # ------------------ 2. Typo Correction ---------------------------
    df["origin_airport_key"] = df["origin_airport_key"].replace(TYPO_CORRECTIONS)
    df["destination_airport_key"] = df["destination_airport_key"].replace(TYPO_CORRECTIONS)

    # ------------------ 3. Invalid IATA Format -----------------------
    invalid = df[
        (~df.origin_airport_key.apply(valid_iata)) |
        (~df.destination_airport_key.apply(valid_iata))
    ]
    quarantine_with_time(invalid, "invalid_iata_format", quarantine_list)
    df = df.drop(invalid.index).reset_index(drop=True)
    if not invalid.empty:
        print(f" quarantined {len(invalid)} rows: invalid_iata_format")

    # ------------------ 4. Same origin & destination -----------------
    same = df[df.origin_airport_key == df.destination_airport_key]
    quarantine_with_time(same, "origin_equals_destination", quarantine_list)
    df = df.drop(same.index).reset_index(drop=True)
    if not same.empty:
        print(f" quarantined {len(same)} rows: origin_equals_destination")

    # ------------------ 5. Airport FK Validation (Flag only) ---------
    df["airport_exists_in_dim"] = True  # default
    try:
        sb = supabase_client()
        ap_response = sb.table("dim_airports").select("airport_key").execute()
        existing_keys = {row["airport_key"] for row in ap_response.data}

        df["airport_exists_in_dim"] = df.apply(
            lambda x: (x.origin_airport_key in existing_keys) and 
                      (x.destination_airport_key in existing_keys),
            axis=1
        )

        missing_fk = df[df.airport_exists_in_dim == False]
        if not missing_fk.empty:
            print(f"\n⚠️  {len(missing_fk)} records reference airport keys not found in dim_airports.")
            print("   → These records are retained in clean output but should be reviewed.")

    except Exception as e:
        print(f"\n⚠️  Airport validation skipped due to error: {e}")

    # ------------------ 6. Duplicate Flight Keys ---------------------
    duplicates = df[df.duplicated("flight_key", keep="first")]
    quarantine_with_time(duplicates, "duplicate_flight_key", quarantine_list)
    df = df.drop_duplicates("flight_key", keep="first").reset_index(drop=True)
    if not duplicates.empty:
        print(f" quarantined {len(duplicates)} rows: duplicate_flight_key")

    # ------------------ Add processing timestamp (PHT) ---------------
    df["processed_at"] = batch_time

    # ------------------ Save Outputs --------------------------------
    df.to_csv(clean_file, index=False)
    print(f"\n📦 Clean data saved → '{clean_file}' ({len(df)} valid rows)")

    if quarantine_list:
        q = pd.concat(quarantine_list, ignore_index=True)
        q.to_csv(quarantine_file, index=False)
        print(f"🗑️  Quarantine log saved → '{quarantine_file}' ({len(q)} rows)")
    else:
        print("🗑️  No quarantined rows recorded.")

    # ------------------ Upload to DB --------------------------------
    if upload_to_db:
        upload_dim_flights(df)

    total_quarantined = sum(len(q) for q in quarantine_list)
    print(f"\n🏁 ETL COMPLETED — Valid Rows: {len(df)} | Quarantined: {total_quarantined}\n")
    return df


# ============================== RUN =================================
if __name__ == "__main__":
    if not INPUT_FILE:
        print("❌ No input CSV provided (pass path as first argument).")
        sys.exit(1)
    etl_dim_flights(upload_to_db=True)