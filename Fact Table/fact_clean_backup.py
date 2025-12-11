# -----------------------------------------------------------
# FULL ETL SCRIPT — CLEAN → VALIDATE → ENFORCE CONSISTENCY → HISTORY → UPSERT
# - Cleans passenger_key to standardized P#### range (case-insensitive)
# - Cleans flight_key (removes dashes/spaces, uppercases)
# - Quarantines if same transaction_id has different passenger_key
# - Validates dims: dim_passenger, dim_date, dim_flights, dim_airline
# - Logs every upsert to fact_history.csv with PH timestamp & operation
# - Uses Philippine Time (UTC+8) for all lineage timestamps
# -----------------------------------------------------------

import pandas as pd
import re
import os
import sys
from datetime import datetime, timezone, timedelta
from supabase import create_client
from dotenv import load_dotenv

# Load environment variables securely
load_dotenv()

# -----------------------------------------------------------
# HELPERS
# -----------------------------------------------------------

def normalize_colname(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).strip().lower())


def standardize_passenger_key(key):
    """
    Standardizes any passenger identifier to our warehouse scheme.

    Rules:
    - Treat input case-insensitively (p1011 -> P1011 as baseline).
    - If it's purely digits, convert to P + (digits + 1000).
    - If it starts with P (any case) followed by digits, take last 4 digits,
      add 1000, return P####.
    - Otherwise, just upper-case the string as a fallback.
    """
    if pd.isna(key) or str(key).strip() == '':
        return None

    raw = str(key).strip()
    s = raw.upper()

    # If it's only digits -> "P" + (digits + 1000)
    if s.isdigit():
        try:
            num = int(s)
            return f"P{num + 1000}"
        except ValueError:
            return s

    # If starts with P followed by something (possibly with non-digits)
    if s.startswith('P'):
        # extract digits after P
        digits = re.sub(r"\D", "", s[1:])
        if digits:
            last_4 = digits[-4:].zfill(4)
            try:
                new_num = int(last_4) + 1000
                return f"P{new_num}"
            except ValueError:
                # fallback to just uppercase
                return s
        return s

    # Fallback: just uppercase original
    return s


def clean_to_2_decimals(val):
    if pd.isna(val) or str(val).strip() == '':
        return 0.00
    clean = re.sub(r'[^\d.]', '', str(val))
    try:
        return round(float(clean), 2)
    except Exception:
        return 0.00


def parse_date_to_key(date_str):
    if pd.isna(date_str) or str(date_str).strip() == '':
        return None
    s = str(date_str).strip()
    formats = ["%Y-%m-%d", "%m/%d/%Y", "%d-%b-%y", "%d-%b-%Y", "%d-%B-%y", "%d-%B-%Y"]
    for fmt in formats:
        try:
            return int(datetime.strptime(s, fmt).strftime("%Y%m%d"))
        except Exception:
            continue
    return None


def is_valid_txn_id(tid):
    return pd.notna(tid) and str(tid).strip().isdigit()


def standardize_flight_key(val):
    """
    Cleans flight codes like 'WN-500', 'wn 500', 'WN_500' → 'WN500'.
    Keeps only letters + digits, uppercases.
    """
    if pd.isna(val) or not str(val).strip():
        return None
    s = str(val).strip().upper()
    # Remove all non-alphanumeric characters
    s = re.sub(r'[^A-Z0-9]', '', s)
    return s if s else None


def extract_airline_key_from_clean_flight(flight_key):
    """
    Assumes flight_key is already standardized: airline code is first 2 letters.
    """
    if flight_key is None:
        return None
    s = str(flight_key).strip().upper()
    if len(s) >= 2:
        return s[:2]
    return None


# -----------------------------------------------------------
# SUPABASE UPLOAD & HISTORY
# -----------------------------------------------------------

def upload_to_supabase(df, table_name="fact_sales"):
    if df.empty:
        print("⚠️ Nothing to upload.")
        return

    supabase_url = os.getenv("SUPABASE_URL")
    supabase_key = os.getenv("SUPABASE_SERVICE_KEY")
    if not supabase_url or not supabase_key:
        raise ValueError("❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY")

    supabase = create_client(supabase_url, supabase_key)

    # Ensure table exists via RPC
    try:
        supabase.rpc("create_fact_sales_if_not_exists").execute()
        print(f"✅ Table '{table_name}' is ready.")
    except Exception as e:
        print(f"⚠️ Table check warning: {e}")

    df_upload = df.copy()
    price_cols = ['ticket_price', 'taxes', 'baggage_fees', 'total_amount']
    for col in price_cols:
        if col in df_upload.columns:
            df_upload[col] = pd.to_numeric(df_upload[col], errors='coerce').fillna(0.0)

    if 'date_key' in df_upload.columns:
        df_upload['date_key'] = pd.to_numeric(df_upload['date_key'], errors='coerce').astype('Int64')
    if 'airline_key' in df_upload.columns:
        df_upload['airline_key'] = df_upload['airline_key'].astype(object)

    # Supabase needs None instead of NaN
    df_upload = df_upload.where(pd.notnull(df_upload), None)
    records = df_upload.to_dict(orient='records')

    try:
        response = supabase.table(table_name).upsert(
            records,
            on_conflict="transaction_id"
        ).execute()

        # Count inserts vs updates if RPC response supports it
        inserted = sum(1 for r in response.data if r.get("status") != "UPDATE")
        updated = len(response.data) - inserted
        print(f"✅ Upsert complete: {inserted} inserted, {updated} updated in '{table_name}'")
    except Exception as e:
        print(f"❌ Upsert failed: {e}")
        if "42P10" in str(e):
            print("💡 Ensure 'transaction_id' is PRIMARY KEY.")
        raise


def log_to_history(df, history_file, supabase, table_name="fact_sales"):
    if df.empty:
        return

    # Fetch existing transaction_ids to label operations as INSERT/UPDATE
    try:
        existing_response = supabase.table(table_name).select("transaction_id").execute()
        existing_ids = {str(row["transaction_id"]) for row in existing_response.data}
    except Exception as e:
        print(f"⚠️ Could not fetch existing IDs: {e}")
        existing_ids = set()

    df_hist = df.copy()
    ph_tz = timezone(timedelta(hours=8))
    df_hist['history_at'] = datetime.now(ph_tz).strftime("%Y-%m-%d %H:%M:%S")
    df_hist['operation'] = df_hist['transaction_id'].apply(
        lambda tid: 'UPDATE' if str(tid) in existing_ids else 'INSERT'
    )

    hist_cols = [
        'history_at', 'operation',
        'transaction_id', 'date_key', 'passenger_key', 'flight_key', 'airline_key',
        'ticket_price', 'taxes', 'baggage_fees', 'total_amount', 'source_channel'
    ]
    for col in hist_cols:
        if col not in df_hist.columns:
            df_hist[col] = ''
    df_hist = df_hist[hist_cols]

    if os.path.isfile(history_file):
        df_hist.to_csv(history_file, mode='a', header=False, index=False)
    else:
        df_hist.to_csv(history_file, index=False)

    print(f"📜 Appended {len(df_hist)} records to history: {history_file}")


# -----------------------------------------------------------
# DIMENSION VALIDATION & TRANSACTION CONSISTENCY
# -----------------------------------------------------------

def validate_dimensions_and_quarantine(clean_df, quarantine_file, supabase):
    if clean_df.empty:
        return clean_df

    def fetch_valid_keys(table, key_col):
        try:
            response = supabase.table(table).select(key_col).execute()
            return {row[key_col] for row in response.data if row[key_col] is not None}
        except Exception as e:
            raise RuntimeError(f"❌ Dimension table '{table}' not found. Details: {e}")

    valid_passenger_keys = fetch_valid_keys("dim_passenger", "passenger_key")
    valid_date_keys = fetch_valid_keys("dim_date", "date_key")
    valid_flight_keys = fetch_valid_keys("dim_flights", "flight_key")
    valid_airline_keys = fetch_valid_keys("dim_airline", "airline_key")

    invalid_mask = pd.Series([False] * len(clean_df), index=clean_df.index)
    quarantine_reasons = pd.Series([''] * len(clean_df), index=clean_df.index)

    def mark_invalid(series, valid_set, reason_msg):
        nonlocal invalid_mask, quarantine_reasons
        series_clean = series.fillna(pd.NA)
        missing = ~series_clean.isin(valid_set)
        quarantine_reasons[missing & ~invalid_mask] += reason_msg + "; "
        invalid_mask |= missing

    mark_invalid(clean_df['passenger_key'], valid_passenger_keys,
                 "passenger_key not in dim_passenger")
    mark_invalid(pd.to_numeric(clean_df['date_key'], errors='coerce').astype('Int64'),
                 valid_date_keys, "date_key not in dim_date")
    mark_invalid(clean_df['flight_key'], valid_flight_keys,
                 "flight_key not in dim_flights")
    mark_invalid(clean_df['airline_key'], valid_airline_keys,
                 "airline_key not in dim_airline")

    valid_df = clean_df[~invalid_mask].copy()
    invalid_df = clean_df[invalid_mask].copy()

    if not invalid_df.empty:
        ph_tz = timezone(timedelta(hours=8))
        invalid_df['detected_at'] = datetime.now(ph_tz).strftime("%Y-%m-%d %H:%M:%S")
        invalid_df['quarantine_reason'] = quarantine_reasons[invalid_mask].str.rstrip("; ")

        if os.path.isfile(quarantine_file):
            invalid_df.to_csv(quarantine_file, mode='a', header=False, index=False)
        else:
            invalid_df.to_csv(quarantine_file, index=False)

        print(f"🔍 Quarantined {len(invalid_df)} rows due to missing dimension keys.")

    return valid_df


def enforce_transaction_consistency(clean_df, quarantine_file, supabase, table_name="fact_sales"):
    """
    Quarantines rows where transaction_id already exists but with a different passenger_key.
    """
    if clean_df.empty:
        return clean_df

    try:
        existing_response = supabase.table(table_name).select(
            "transaction_id, passenger_key"
        ).execute()
        existing_map = {str(row["transaction_id"]): row["passenger_key"]
                        for row in existing_response.data}
    except Exception as e:
        print(f"⚠️ Warning: Could not fetch existing records for consistency check: {e}")
        existing_map = {}

    inconsistent_mask = pd.Series([False] * len(clean_df), index=clean_df.index)
    reasons = pd.Series([''] * len(clean_df), index=clean_df.index)

    for idx, row in clean_df.iterrows():
        tid = str(row['transaction_id'])
        new_pax = row['passenger_key']
        if tid in existing_map:
            existing_pax = existing_map[tid]
            if existing_pax != new_pax:
                inconsistent_mask.loc[idx] = True
                reasons.loc[idx] = (
                    f"transaction_id {tid} reassigned from passenger_key "
                    f"'{existing_pax}' to '{new_pax}'"
                )

    consistent_df = clean_df[~inconsistent_mask].copy()
    inconsistent_df = clean_df[inconsistent_mask].copy()

    if not inconsistent_df.empty:
        ph_tz = timezone(timedelta(hours=8))
        inconsistent_df['detected_at'] = datetime.now(ph_tz).strftime("%Y-%m-%d %H:%M:%S")
        inconsistent_df['quarantine_reason'] = reasons[inconsistent_mask]

        if os.path.isfile(quarantine_file):
            inconsistent_df.to_csv(quarantine_file, mode='a', header=False, index=False)
        else:
            inconsistent_df.to_csv(quarantine_file, index=False)

        print(f"🔒 Quarantined {len(inconsistent_df)} rows due to "
              f"transaction_id/passenger_key mismatch.")

    return consistent_df


# -----------------------------------------------------------
# MAIN CLEANING / TRANSFORM FUNCTION
# -----------------------------------------------------------

def clean_travel_sales_final(input_file, clean_file, quarantine_file,
                             mapping_file, history_file, upload_to_db=True):
    if not os.path.isfile(input_file):
        raise FileNotFoundError(f"Input file not found: '{input_file}'")

    df = pd.read_csv(input_file, dtype=str)

    col_map_norm = {normalize_colname(col): col for col in df.columns}

    def pick_col(options, required=False, label=""):
        for opt in options:
            norm = normalize_colname(opt)
            if norm in col_map_norm:
                return col_map_norm[norm], norm
        if required:
            raise ValueError(
                f"❌ Missing required column(s) {options}. "
                f"Found headers: {list(df.columns)}"
            )
        return None, None

    passenger_col, passenger_norm = pick_col(
        ["passengerid", "passenger_id", "passengerkey", "passenger_key"],
        required=True, label="passenger"
    )
    flight_col, flight_norm = pick_col(
        ["flightid", "flight_id", "flightkey", "flight_key"],
        required=True, label="flight"
    )
    date_col, date_norm = pick_col(
        ["transactiondate", "transaction_date", "datekey", "date_key", "date"],
        required=False, label="date"
    )
    txn_col, txn_norm = pick_col(
        ["transactionid", "transaction_id", "txn_id"],
        required=True, label="transaction_id"
    )

    # Determine source based on which date field we found
    if date_norm in {"datekey", "date_key"}:
        source = "Corporate"
    elif date_col:
        source = "Travel Agency"
    else:
        source = "Travel Agency"  # default

    # Normalize TransactionID column
    df.rename(columns={txn_col: 'TransactionID'}, inplace=True)

    # Ensure essential columns exist
    for col in [passenger_col, flight_col]:
        if col and col not in df.columns:
            df[col] = None
    if date_col and date_col not in df.columns:
        df[date_col] = None

    # Build mapping of original → standardized passenger_key
    valid_passenger_mask = df[passenger_col].notna() & (df[passenger_col].str.strip() != '')
    mapping_df = df[valid_passenger_mask].copy()
    mapping_df['standardized'] = mapping_df[passenger_col].apply(standardize_passenger_key)
    mapping_output = mapping_df[[passenger_col, 'standardized']].copy()
    mapping_output.columns = ['original_passenger_id', 'standardized_passenger_key']
    mapping_output = mapping_output.dropna(subset=['original_passenger_id'])

    # Pre-clean quarantine: missing pax/flight or duplicate TransactionID
    missing_mask = (
        df[passenger_col].isna() |
        (df[passenger_col].str.strip() == '') |
        df[flight_col].isna() |
        (df[flight_col].str.strip() == '')
    )
    valid_rows = df[~missing_mask].copy()
    duplicate_mask = valid_rows.duplicated(subset=['TransactionID'], keep='first')

    quarantine_df = pd.concat(
        [df[missing_mask], valid_rows[duplicate_mask]]
    ).copy()
    clean_df = valid_rows[~duplicate_mask].copy()

    if not quarantine_df.empty:
        ph_tz = timezone(timedelta(hours=8))
        quarantine_df['detected_at'] = datetime.now(ph_tz).strftime("%Y-%m-%d %H:%M:%S")
        quarantine_df['quarantine_reason'] = quarantine_df.apply(
            lambda row: (
                "Missing PassengerID/FlightID" if (
                    pd.isna(row[passenger_col]) or str(row[passenger_col]).strip() == '' or
                    pd.isna(row[flight_col]) or str(row[flight_col]).strip() == ''
                ) else "Duplicate TransactionID"
            ),
            axis=1
        )

    print(f"✅ Clean rows after dedupe & missing: {len(clean_df)}")
    print(f"🚫 Quarantined rows (pre-validation): {len(quarantine_df)}")

    # Repair invalid transaction IDs
    invalid_txn_mask = ~clean_df['TransactionID'].apply(is_valid_txn_id)
    if invalid_txn_mask.any():
        valid_ids = pd.to_numeric(
            clean_df[~invalid_txn_mask]['TransactionID'], errors='coerce'
        )
        max_id = int(valid_ids.max()) if not valid_ids.empty else 40000
        next_id = max_id + 1
        new_ids = [str(next_id + i) for i in range(invalid_txn_mask.sum())]
        clean_df.loc[invalid_txn_mask, 'TransactionID'] = new_ids
        print(f"🔧 Repaired {invalid_txn_mask.sum()} invalid IDs: {new_ids}")

    clean_df = clean_df[clean_df['TransactionID'].apply(is_valid_txn_id)].copy()
    clean_df.drop_duplicates(subset=['TransactionID'], keep='first', inplace=True)

    # Only proceed if we still have rows
    if not clean_df.empty:
        # Passenger key standardization (now case-insensitive)
        clean_df['passenger_key'] = clean_df[passenger_col].apply(standardize_passenger_key)

        # Date handling
        if source == 'Travel Agency':
            clean_df['date_key'] = clean_df[date_col].apply(parse_date_to_key)
        else:
            # Corporate: assume numeric YYYYMMDD, but still coerce gracefully
            def clean_corporate_date(val):
                if pd.isna(val) or str(val).strip() == '':
                    return None
                try:
                    return int(float(str(val).strip()))
                except (ValueError, TypeError):
                    return None
            clean_df['date_key'] = clean_df[date_col].apply(clean_corporate_date)

        # Monetary fields
        def get_price_col(df_local, possible_names):
            for name in possible_names:
                if name in df_local.columns:
                    return df_local[name].apply(clean_to_2_decimals)
            return pd.Series([0.00] * len(df_local))

        clean_df['ticket_price'] = get_price_col(clean_df, ['TicketPrice', 'ticketprice'])
        clean_df['taxes'] = get_price_col(clean_df, ['Taxes', 'taxes'])
        clean_df['baggage_fees'] = get_price_col(clean_df, ['BaggageFees', 'baggagefees'])
        clean_df['total_amount'] = get_price_col(clean_df, ['TotalAmount', 'totalamount'])

        # Rename + clean flight_key
        clean_df.rename(columns={flight_col: 'flight_raw'}, inplace=True)
        clean_df['flight_key'] = clean_df['flight_raw'].apply(standardize_flight_key)

        # Airline key from cleaned flight_key
        clean_df['airline_key'] = clean_df['flight_key'].apply(
            extract_airline_key_from_clean_flight
        )

        # Final transaction_id column name
        clean_df.rename(columns={'TransactionID': 'transaction_id'}, inplace=True)

        # Source channel
        clean_df['source_channel'] = source

        # Final column order
        output_cols = [
            'transaction_id', 'date_key', 'passenger_key', 'flight_key', 'airline_key',
            'ticket_price', 'taxes', 'baggage_fees', 'total_amount', 'source_channel'
        ]
        for col in output_cols:
            if col not in clean_df.columns:
                clean_df[col] = ''
        clean_df = clean_df[output_cols]

        # Ensure numeric/two-decimal format
        for col in ['ticket_price', 'taxes', 'baggage_fees', 'total_amount']:
            clean_df[col] = pd.to_numeric(clean_df[col], errors='coerce').fillna(0.00)
            clean_df[col] = clean_df[col].map('{:.2f}'.format)

        # date_key as Int64 nullable
        clean_df['date_key'] = pd.to_numeric(
            clean_df['date_key'], errors='coerce'
        ).astype('Int64')

    else:
        clean_df = pd.DataFrame(columns=[
            'transaction_id', 'date_key', 'passenger_key', 'flight_key', 'airline_key',
            'ticket_price', 'taxes', 'baggage_fees', 'total_amount', 'source_channel'
        ])
        clean_df['date_key'] = clean_df['date_key'].astype('Int64')

    # Helper to append to CSV (create if missing)
    def append_to_csv(data_df, filename):
        if data_df.empty:
            if not os.path.isfile(filename):
                data_df.to_csv(filename, index=False)
            return
        if os.path.isfile(filename):
            data_df.to_csv(filename, mode='a', header=False, index=False)
        else:
            data_df.to_csv(filename, index=False)

    append_to_csv(quarantine_df, quarantine_file)
    append_to_csv(clean_df, clean_file)
    append_to_csv(mapping_output, mapping_file)

    print(f"✅ Appended {len(clean_df)} rows to: {clean_file}")
    print(f"🚫 Appended {len(quarantine_df)} rows to: {quarantine_file}")
    print(f"📄 Mapping updated: {mapping_file} ({len(mapping_output)} entries)")
    print(f"📡 Source channel: {source}")

    # -------------------------------------------------------
    # DB VALIDATION + HISTORY + UPSERT
    # -------------------------------------------------------
    if upload_to_db and not clean_df.empty:
        supabase_url = os.getenv("SUPABASE_URL")
        supabase_key = os.getenv("SUPABASE_SERVICE_KEY")
        if not supabase_url or not supabase_key:
            raise ValueError("❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY")
        supabase = create_client(supabase_url, supabase_key)

        print("🔍 Validating dimensional keys...")
        clean_df = validate_dimensions_and_quarantine(clean_df, quarantine_file, supabase)

        if not clean_df.empty:
            print("🔐 Enforcing transaction_id ↔ passenger_key consistency...")
            clean_df = enforce_transaction_consistency(clean_df, quarantine_file, supabase)

        if not clean_df.empty:
            print("📜 Logging to history...")
            log_to_history(clean_df, history_file, supabase)
            upload_to_supabase(clean_df)
        else:
            print("📭 No valid rows after all validations.")
    elif upload_to_db:
        print("📭 Nothing to process.")


# -----------------------------------------------------------
# ENTRYPOINT
# -----------------------------------------------------------

if __name__ == "__main__":
    input_file_arg = sys.argv[1] if len(sys.argv) > 1 else "travel_agency_sales_001.csv"
    clean_travel_sales_final(
        input_file=input_file_arg,
        clean_file="fact_clean.csv",
        quarantine_file="fact_quarantine.csv",
        mapping_file="fact_passenger_mapping.csv",
        history_file="fact_history.csv",
        upload_to_db=True
    )
