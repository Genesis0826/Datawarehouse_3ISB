# -----------------------------------------------------------
# DIMENSION ETL: dim_airline
# - Auto-detects input CSV file from directory
# - Keeps airline_key exactly as provided (no regeneration)
# - Updates existing records if details changed
# - Logs OLD version to history CSV when changed
# - Drops exact duplicates (no upsert, no log)
# - New records inserted normally
# - History stored ONLY in CSV (no extra DB tables)
# - Timestamps in Philippine Time (PHT / Asia/Manila)
# - Quarantine retains FULL original row + metadata
# - All output columns explicitly ordered
# - Clean file OVERWRITTEN each run (reflects current payload only)
# - Detailed diagnostics to explain empty clean output
# - Added: Structured I/O for web/HTML integration
# -----------------------------------------------------------

import pandas as pd
import os
import re
import sys
import glob
import numpy as np
from datetime import datetime
from zoneinfo import ZoneInfo
from supabase import create_client
from dotenv import load_dotenv

load_dotenv()

def now_pht_str():
    return datetime.now(ZoneInfo("Asia/Manila")).strftime("%Y-%m-%d %H:%M:%S %Z")

def clean_airline_name(name):
    if pd.isna(name) or str(name).strip() in ('', 'nan', 'None'):
        return None
    return re.sub(r'\s+', ' ', str(name).strip()).title()

def normalize_colname(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).strip().lower())


def pick_column(df, candidates):
    norm_map = {normalize_colname(c): c for c in df.columns}
    for cand in candidates:
        norm = normalize_colname(cand)
        if norm in norm_map:
            return norm_map[norm]
    return ""


def clean_alliance(alliance):
    if pd.isna(alliance) or str(alliance).strip() in ('', 'nan', 'None'):
        return None
    return re.sub(r'\s+', ' ', str(alliance).strip()).title()

def upload_to_supabase(df):
    if df.empty:
        return
    supabase_url = os.getenv("SUPABASE_URL")
    supabase_key = os.getenv("SUPABASE_SERVICE_KEY")
    if not supabase_url or not supabase_key:
        raise ValueError("❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY in .env")
    
    supabase = create_client(supabase_url, supabase_key)
    supabase.rpc("create_dim_airline_if_not_exists").execute()
    
    try:
        df = df.where(pd.notnull(df), None)
        records = df.to_dict(orient='records')
        supabase.rpc("upsert_dim_airline_batch", {"p_rows": records}).execute()
        print(f"✅ Upserted {len(records)} rows to 'dim_airline'")
    except Exception as e:
        print(f"❌ Upsert failed: {e}")
        raise

def append_to_csv(df, filename):
    """Append DataFrame to CSV (create if not exists)."""
    if df.empty:
        return
    mode = 'a' if os.path.isfile(filename) else 'w'
    header = not os.path.isfile(filename)
    df.to_csv(filename, mode=mode, header=header, index=False)

def log_run_summary(summary_file, data):
    """Log high-level run metrics for auditing."""
    summary_df = pd.DataFrame([data])
    append_to_csv(summary_df, summary_file)

def find_latest_input_file(input_dir=".", filename_pattern="airline"):
    """
    Find the latest CSV file in input_dir matching the pattern.
    Returns full path or None if not found.
    """
    pattern = os.path.join(input_dir, f"{filename_pattern}*.csv")
    candidates = glob.glob(pattern)
    if not candidates:
        pattern_all = os.path.join(input_dir, "*.csv")
        candidates = glob.glob(pattern_all)
    if not candidates:
        return None
    latest_file = max(candidates, key=os.path.getmtime)
    return latest_file

def clean_airline_dimension(
    input_file=None,           # Optional: explicit file
    input_dir=".",             # Directory to auto-scan if input_file not given
    filename_pattern="airline",# Pattern to match (e.g., "airline" → airline_2025.csv)
    clean_file="dim_airline_clean.csv",
    quarantine_file="airline_quarantine.csv",
    history_file="dim_airline_history.csv",
    runs_log_file="dim_airline_runs.csv",
    upload_to_db=True
):
    # Auto-detect input file if not provided
    if input_file is None:
        input_file = find_latest_input_file(input_dir, filename_pattern)
        if input_file is None:
            raise FileNotFoundError(
                f"❌ No CSV file found in '{input_dir}' matching pattern '{filename_pattern}*.csv' or any .csv"
            )
    elif not os.path.isfile(input_file):
        raise FileNotFoundError(f"❌ Input file not found: '{input_file}'")

    run_timestamp = now_pht_str()
    print("=" * 60)
    print(f"🛫 Starting Airline ETL Run at: {run_timestamp}")
    print(f"📁 Input file: {input_file}")
    print("=" * 60)

    # --- 1. EXTRACT ---
    print("📥 Extracting airline data...")
    df_raw = pd.read_csv(
        input_file,
        on_bad_lines='skip',
        dtype=str,
        keep_default_na=False,
        na_values=[]
    )
    original_row_count = len(df_raw)
    print(f"✅ Loaded {original_row_count} raw rows from '{input_file}'.")

    # Work on copies
    df = df_raw.copy()
    quarantine_dfs = []

    # --- 2. FILTER: Junk Rows ---
    junk_patterns = ["Coffee spill", "Data corruption", "Vertical split", "limit hit", "null byte"]
    junk_mask = df.apply(
        lambda col: col.astype(str).str.contains('|'.join(junk_patterns), case=False, na=False)
    ).any(axis=1)
    if junk_mask.any():
        junk_rows = df_raw[junk_mask].copy()
        junk_rows['quarantine_reason'] = 'Junk Row'
        junk_rows['quarantined_at'] = run_timestamp
        quarantine_dfs.append(junk_rows)
        df = df[~junk_mask].copy()
    after_junk = len(df)
    print(f"🧹 → After junk filter: {after_junk} rows remain.")

    # --- 3. NORMALIZE COLUMNS ---
    col_map = {col.lower().strip(): col for col in df.columns}
    rename_map = {}
    # broaden matching using normalize helper
    def match_col(candidates, target):
        for cand in candidates:
            nc = normalize_colname(cand)
            for existing in df.columns:
                if normalize_colname(existing) == nc:
                    rename_map[existing] = target
                    return
    match_col(['airlinekey','airline_key','airline key'], 'airline_key')
    match_col(['airlinename','airline_name','airline name'], 'airline_name')
    match_col(['alliance'], 'alliance')

    df.rename(columns=rename_map, inplace=True)

    for col in ['airline_key', 'airline_name', 'alliance']:
        if col not in df.columns:
            df[col] = None

    working_df = df[['airline_key', 'airline_name', 'alliance']].copy()

    # --- 4. CLEAN FIELDS ---
    working_df['airline_key'] = working_df['airline_key'].astype(str).str.strip()
    working_df['airline_key'] = working_df['airline_key'].replace(['', 'nan', 'None'], np.nan)
    working_df['airline_name'] = working_df['airline_name'].apply(clean_airline_name)
    working_df['alliance'] = working_df['alliance'].apply(clean_alliance)
    working_df['alliance'] = working_df['alliance'].fillna('No Alliance')

    # --- 5. QUARANTINE: Missing airline_key ---
    missing_key_mask = working_df['airline_key'].isna()
    if missing_key_mask.any():
        missing_rows_raw = df_raw.loc[missing_key_mask].copy()
        missing_rows_raw['quarantine_reason'] = 'Missing Airline Key'
        missing_rows_raw['quarantined_at'] = run_timestamp
        quarantine_dfs.append(missing_rows_raw)
        working_df = working_df[~missing_key_mask].copy()
    after_missing_key = len(working_df)
    print(f"🚫 → After missing key filter: {after_missing_key} rows remain.")

    # --- 6. QUARANTINE: Empty after cleaning ---
    meaningful_mask = working_df[['airline_name', 'alliance']].notna().any(axis=1)
    empty_mask = ~meaningful_mask
    if empty_mask.any():
        empty_rows_raw = df_raw.loc[empty_mask].copy()
        empty_rows_raw['quarantine_reason'] = 'Empty After Cleaning'
        empty_rows_raw['quarantined_at'] = run_timestamp
        quarantine_dfs.append(empty_rows_raw)
        working_df = working_df[meaningful_mask].copy()
    after_clean = len(working_df)
    print(f"🧹 → After cleaning filter: {after_clean} meaningful rows.")

    # --- 7. DEDUPE WITHIN BATCH ---
    dupe_mask = working_df.duplicated(subset=['airline_key'], keep='last')
    if dupe_mask.any():
        dupe_rows_raw = df_raw.loc[dupe_mask].copy()
        dupe_rows_raw['quarantine_reason'] = 'Duplicate Airline Key (within batch)'
        dupe_rows_raw['quarantined_at'] = run_timestamp
        quarantine_dfs.append(dupe_rows_raw)
        working_df = working_df[~dupe_mask].copy()
    after_dedupe = len(working_df)
    print(f"🗑️  → After deduplication: {after_dedupe} unique airline_keys.")

    # --- 8. COMPARE WITH EXISTING DB RECORDS ---
    existing_map = {}
    if upload_to_db and not working_df.empty:
        try:
            supabase_client = create_client(
                os.getenv("SUPABASE_URL"),
                os.getenv("SUPABASE_SERVICE_KEY")
            )
            supabase_client.rpc("create_dim_airline_if_not_exists").execute()
            resp = supabase_client.table("dim_airline").select(
                "airline_key, airline_name, alliance"
            ).execute()
            existing_map = {r['airline_key']: r for r in (resp.data or [])}
            print(f"🔍 → Found {len(existing_map)} existing records in Supabase.")
        except Exception as e:
            print(f"⚠️  → Skipping DB comparison due to error: {e}")

    # --- 9. BUILD UPSERT PAYLOAD ---
    rows_to_upsert = []
    history_records = []

    for idx, row in working_df.iterrows():
        key = row['airline_key']
        if key in existing_map:
            existing = existing_map[key]
            new_alliance = row['alliance'] or 'No Alliance'
            old_alliance = existing.get('alliance') or 'No Alliance'

            is_unchanged = (
                row['airline_name'] == existing.get('airline_name') and
                new_alliance == old_alliance
            )

            if is_unchanged:
                continue  # Skip unchanged
            else:
                history_records.append({
                    'airline_key': key,
                    'airline_name': existing.get('airline_name'),
                    'alliance': old_alliance,
                    'updated_at': run_timestamp
                })
                rows_to_upsert.append({
                    'airline_key': key,
                    'airline_name': row['airline_name'],
                    'alliance': new_alliance
                })
        else:
            # New record
            rows_to_upsert.append({
                'airline_key': key,
                'airline_name': row['airline_name'],
                'alliance': row['alliance'] or 'No Alliance'
            })

    # Final clean DataFrame
    if rows_to_upsert:
        clean_df = pd.DataFrame(rows_to_upsert)
        clean_df = clean_df[['airline_key', 'airline_name', 'alliance']]
    else:
        clean_df = pd.DataFrame(columns=['airline_key', 'airline_name', 'alliance'])

    # --- 10. SAVE OUTPUTS ---
    
    # 💾 Clean file (OVERWRITE — always created)
    clean_df.to_csv(clean_file, index=False)
    print(f"\n💾 Clean payload saved to: {clean_file}")
    print(f"   → Rows to upsert: {len(clean_df)}")

    # 📌 Diagnose empty clean file
    if len(clean_df) == 0:
        if original_row_count == 0:
            print("⚠️  Input file is empty.")
        elif quarantine_dfs:
            total_quarantined = sum(len(q) for q in quarantine_dfs)
            print(f"⚠️  No rows to upsert — all {total_quarantined} rows were quarantined.")
            print("   → Check 'airline_quarantine.csv' for details.")
        elif after_dedupe > 0:
            print("⚠️  No rows to upsert — all records already exist and are unchanged.")
            print("   → No new or modified airlines detected.")
        else:
            print("⚠️  Unexpected: no valid rows processed.")

    # 🗑️ Quarantine (append)
    quarantine_df = pd.DataFrame()
    if quarantine_dfs:
        quarantine_df = pd.concat(quarantine_dfs, ignore_index=True)
        append_to_csv(quarantine_df, quarantine_file)
        print(f"🚨 Quarantined {len(quarantine_df)} rows → {quarantine_file}")

    # 📜 History (append)
    if history_records:
        history_df = pd.DataFrame(history_records)
        history_df = history_df[['airline_key', 'airline_name', 'alliance', 'updated_at']]
        append_to_csv(history_df, history_file)
        print(f"📜 Archived {len(history_df)} changed records → {history_file}")

    # 📊 Run summary
    run_summary = {
        'run_at': run_timestamp,
        'input_file': os.path.basename(input_file),
        'input_rows': original_row_count,
        'clean_rows': len(clean_df),
        'quarantined_rows': sum(len(q) for q in quarantine_dfs),
        'history_rows': len(history_records)
    }
    log_run_summary(runs_log_file, run_summary)
    print(f"📊 Run metrics logged → {runs_log_file}")

    # ☁️ Upload to Supabase
    if upload_to_db and not clean_df.empty:
        upload_to_supabase(clean_df)
    elif upload_to_db and clean_df.empty:
        print("ℹ️  Skipping Supabase upload — no changes detected.")

    print("\n✅ Airline ETL Run Completed!")
    print("=" * 60)

    return clean_df, quarantine_df


def run_airline_etl_from_file(
    input_file_path: str = None,
    input_dir: str = ".",
    filename_pattern: str = "airline",
    output_dir: str = ".",
    upload_to_db: bool = True
) -> dict:
    """
    Web/HTML-friendly wrapper for airline ETL.
    Returns structured, JSON-serializable result for API consumption.
    Can auto-detect input file if input_file_path is None.
    """
    import os

    os.makedirs(output_dir, exist_ok=True)

    clean_file = os.path.join(output_dir, "dim_airline_clean.csv")
    quarantine_file = os.path.join(output_dir, "airline_quarantine.csv")
    history_file = os.path.join(output_dir, "dim_airline_history.csv")
    runs_log_file = os.path.join(output_dir, "dim_airline_runs.csv")

    try:
        clean_df, quarantine_df = clean_airline_dimension(
            input_file=input_file_path,
            input_dir=input_dir,
            filename_pattern=filename_pattern,
            clean_file=clean_file,
            quarantine_file=quarantine_file,
            history_file=history_file,
            runs_log_file=runs_log_file,
            upload_to_db=upload_to_db
        )

        # Count inputs safely
        if input_file_path is None:
            input_file_path = find_latest_input_file(input_dir, filename_pattern)
        try:
            input_rows = len(pd.read_csv(input_file_path))
        except Exception:
            input_rows = 0

        result = {
            "status": "success",
            "input_file": input_file_path,
            "output_files": {
                "clean": clean_file,
                "quarantine": quarantine_file,
                "history": history_file,
                "run_log": runs_log_file
            },
            "metrics": {
                "input_rows": input_rows,
                "clean_rows": len(clean_df),
                "quarantined_rows": len(quarantine_df),
                "history_rows": len(pd.read_csv(history_file)) if os.path.exists(history_file) else 0
            },
            "messages": []
        }

        if len(clean_df) == 0:
            if input_rows == 0:
                result["messages"].append("Input file is empty.")
            elif len(quarantine_df) > 0:
                result["messages"].append(f"All {len(quarantine_df)} rows were quarantined. Check quarantine file.")
            else:
                result["messages"].append("No new or modified airline records detected.")

        return result

    except Exception as e:
        return {
            "status": "error",
            "error_message": str(e),
            "input_file": input_file_path
        }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Airline Dimension ETL")
    parser.add_argument("--input-dir", type=str, default=".", help="Directory to scan for input CSV")
    parser.add_argument("--pattern", type=str, default="airline", help="Filename pattern (e.g., 'airline' for airline*.csv)")
    parser.add_argument("--file", type=str, default=None, help="Explicit input file (overrides auto-detect)")
    args, extra = parser.parse_known_args()

    # If a positional arg is provided (e.g., invoked as `python script.py tmp.csv`), use it.
    positional_file = extra[0] if extra else None
    chosen_file = positional_file or args.file

    clean_airline_dimension(
        input_file=chosen_file,
        input_dir=args.input_dir,
        filename_pattern=args.pattern,
        clean_file="dim_airline_clean.csv",
        quarantine_file="airline_quarantine.csv",
        history_file="dim_airline_history.csv",
        runs_log_file="dim_airline_runs.csv",
        upload_to_db=True
    )
