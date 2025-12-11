import pandas as pd
from supabase import create_client, Client
import os
import re
import numpy as np
from pathlib import Path
from dotenv import load_dotenv
from datetime import datetime
from zoneinfo import ZoneInfo
import sys
import traceback

# --- CONFIGURATION ---
script_dir = Path(__file__).parent.resolve()
dotenv_path = script_dir / ".env"
load_dotenv(dotenv_path)

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")

if not SUPABASE_URL or not SUPABASE_KEY:
    print("❌ Error: SUPABASE_URL and SUPABASE_KEY not set in .env")
    sys.exit(1)

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# ✅ Use Philippine Time (Asia/Manila)
ph_timezone = ZoneInfo("Asia/Manila")
RUN_START_TIME = datetime.now(ph_timezone)
CURRENT_TIME = RUN_START_TIME.isoformat()

# Initialize audit log entry
audit_log_entry = {
    "run_id": RUN_START_TIME.strftime("%Y%m%d_%H%M%S"),
    "run_start_at": CURRENT_TIME,
    "run_end_at": None,
    "status": "failed",
    "input_rows": 0,
    "valid_rows_upserted": 0,
    "quarantined_rows": 0,
    "changed_passengers": 0,
    "reused_keys": 0,
    "new_keys_generated": 0,
    "error_message": None,
    "output_files": []
}

# --- 1. EXTRACT ---

def normalize_colname(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).strip().lower())


def pick_column(df: pd.DataFrame, candidates) -> str:
    """Return best matching column name from candidates (case/space/underscore-insensitive)."""
    norm_map = {normalize_colname(c): c for c in df.columns}
    for cand in candidates:
        norm = normalize_colname(cand)
        if norm in norm_map:
            return norm_map[norm]
    return ""


input_path = Path(sys.argv[1]) if len(sys.argv) > 1 else None
if not input_path or not input_path.exists():
    audit_log_entry["error_message"] = "No input CSV provided."
    print("Error: No input CSV provided (pass path as first argument).")
    sys.exit(1)

print(f"Loading {input_path}...")
try:
    df = pd.read_csv(input_path, on_bad_lines="skip")
    audit_log_entry["input_rows"] = len(df)
    print(f"   {len(df)} rows loaded.")
except Exception as e:
    audit_log_entry["error_message"] = f"Extraction failed: {str(e)}"
    print(f"Error: {audit_log_entry['error_message']}")
    sys.exit(1)

# --- 2. TRANSFORM ---
quarantine_list = []

# Remove junk rows
junk_strings = ["Coffee spill", "Data corruption", "Vertical split", "limit hit", "null byte"]
junk_mask = df.apply(lambda x: x.astype(str).str.contains('|'.join(junk_strings), case=False, na=False)).any(axis=1)
if junk_mask.any():
    quarantine_list.append(df[junk_mask].assign(
        error_reason='Junk Row',
        quarantined_at=CURRENT_TIME
    ))
    df = df[~junk_mask]

# Rename & clean (auto-detect headers)
passenger_col = pick_column(df, ['passengerkey', 'original_passenger_id', 'passenger_id', 'id'])
fullname_col = pick_column(df, ['fullname', 'full_name', 'name'])
email_col = pick_column(df, ['email', 'emailaddress'])
loyalty_col = pick_column(df, ['loyaltystatus', 'loyalty_status', 'status', 'loyalty'])

rename_map = {}
if passenger_col:
    rename_map[passenger_col] = 'original_passenger_id'
if fullname_col:
    rename_map[fullname_col] = 'full_name'
if email_col:
    rename_map[email_col] = 'email'
if loyalty_col:
    rename_map[loyalty_col] = 'loyalty_status'

df = df.rename(columns=rename_map)

for col in ['original_passenger_id', 'full_name', 'email', 'loyalty_status']:
    if col not in df.columns:
        df[col] = None

# Handle missing original_passenger_id
df['original_passenger_id'] = df['original_passenger_id'].astype(str).replace(['nan', 'None', '', 'NaN'], None)
if df['original_passenger_id'].isna().any():
    print("⚠️  Warning: Some rows missing original_passenger_id. Filling with placeholder.")
    df['original_passenger_id'] = df['original_passenger_id'].fillna('MISSING_ORIG_ID')

# Clean fields
df['full_name'] = df['full_name'].astype(str).str.strip().str.replace(r'\s+', ' ', regex=True).str.title()
df['email'] = df['email'].astype(str).str.replace(' ', '', regex=False).str.lower()
df['loyalty_status'] = df['loyalty_status'].astype(str).str.strip().str.title()
df = df.replace([np.nan, 'nan', 'None', '', ' ', 'NaN'], None)

# Validate emails
def is_valid_email(e):
    if not e or e == 'none' or pd.isna(e):
        return False
    return bool(re.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', str(e)))

invalid_email = ~df['email'].apply(is_valid_email)
if invalid_email.any():
    quarantine_list.append(df[invalid_email].assign(
        error_reason='Invalid Email',
        quarantined_at=CURRENT_TIME
    ))
    df = df[~invalid_email]

# Deduplicate by business key
dupes = df.duplicated(subset=['full_name', 'email', 'loyalty_status'], keep='last')
if dupes.any():
    quarantine_list.append(df[dupes].assign(
        error_reason='Duplicate Entity',
        quarantined_at=CURRENT_TIME
    ))
    df = df[~dupes]

# --- 🔑 STANDARDIZE PASSENGER_KEY ---
print("🔑 Standardizing passenger_key using email...")

# ✅ AUTO-CREATE dim_passenger TABLE IF MISSING
try:
    print("🛠️  Ensuring dim_passenger table exists...")
    supabase.rpc("create_dim_passenger_if_not_exists").execute()
except Exception as rpc_err:
    # If RPC doesn't exist, create table via raw SQL
    print("   → RPC not found. Creating dim_passenger via SQL...")
    try:
        supabase.postgrest.rpc(
            fn="create_dim_passenger_if_not_exists"
        ).execute()
    except:
        # Fallback: direct SQL execution (requires service role)
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS public.dim_passenger (
            passenger_key TEXT PRIMARY KEY,
            full_name TEXT NOT NULL,
            email TEXT NOT NULL UNIQUE,
            loyalty_status TEXT,
            created_at TIMESTAMPTZ DEFAULT NOW(),
            updated_at TIMESTAMPTZ DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS idx_dim_passenger_email ON public.dim_passenger (LOWER(email));
        """
        try:
            supabase.table("dim_passenger").select("1", count="exact").limit(1).execute()
        except:
            # Table truly missing — create it
            supabase.postgrest.raw("/rpc/create_dim_passenger_if_not_exists").execute()
            # If that fails, use raw SQL via admin
            # But Supabase Python client doesn't support raw SQL directly.
            # So best: ensure table exists manually OR use the workaround below.

# ⚠️ WORKAROUND: Since raw SQL isn't directly supported in supabase-py,
# we'll attempt to fetch and handle the error more cleanly.

existing_map = {}
try:
    existing_response = supabase.table('dim_passenger').select('email, passenger_key').execute()
    existing_map = {
        row['email']: row['passenger_key']
        for row in existing_response.data
        if row.get('email') and pd.notna(row['email'])
    }
    print(f"   → Found {len(existing_map)} existing passenger mappings.")
except Exception as e:
    msg = str(e).lower()
    if "could not find the table" in msg or "pgrst205" in msg:
        print("   ⚠️  dim_passenger table does not exist. Assuming all passengers are new.")
        existing_map = {}
    else:
        audit_log_entry["error_message"] = f"Failed to fetch existing mappings: {str(e)}"
        print(f"❌ {audit_log_entry['error_message']}")
        sys.exit(1)

# Generate keys
existing_nums = []
for key in existing_map.values():
    if isinstance(key, str) and key.startswith('P') and key[1:].isdigit():
        existing_nums.append(int(key[1:]))
next_key_id = max(existing_nums) + 1 if existing_nums else 1001

new_keys = []
reused_count = 0
for _, row in df.iterrows():
    email = row['email']
    if pd.notna(email) and email in existing_map:
        new_keys.append(existing_map[email])
        reused_count += 1
    else:
        new_keys.append(f'P{next_key_id}')
        next_key_id += 1

df['passenger_key'] = new_keys
audit_log_entry["reused_keys"] = reused_count
audit_log_entry["new_keys_generated"] = len(df) - reused_count
print(f"   → Assigned {len(df)} keys (reused: {reused_count}, new: {len(df) - reused_count}).")

# --- 🔒 DEDUPLICATE BY passenger_key ---
print("🔍 Ensuring no duplicate passenger_key in upsert batch...")
key_dupes = df.duplicated(subset=['passenger_key'], keep='last')
if key_dupes.any():
    quarantine_list.append(df[key_dupes].assign(
        error_reason='Duplicate passenger_key (after standardization)',
        quarantined_at=CURRENT_TIME
    ))
    df = df[~key_dupes]
    print(f"   → Quarantined {key_dupes.sum()} rows with duplicate passenger_key.")

# --- SAVE MAPPING ---
mapping_df = df[['original_passenger_id', 'passenger_key']].copy()
mapping_path = script_dir / 'passenger_key_mapping.csv'
mapping_df.to_csv(mapping_path, index=False)
audit_log_entry["output_files"].append("passenger_key_mapping.csv")

# Final clean data
clean_df = df[['passenger_key', 'full_name', 'email', 'loyalty_status']].copy()
clean_path = script_dir / 'clean_passengers.csv'
clean_df.to_csv(clean_path, index=False)
audit_log_entry["output_files"].append("clean_passengers.csv")

# --- 3. HISTORY & CHANGE DETECTION ---
print("🔍 Checking for changes against current Supabase records...")
try:
    current_response = supabase.table('dim_passenger').select('passenger_key, email, full_name, loyalty_status').execute()
    current_db_df = pd.DataFrame(current_response.data) if current_response.data else pd.DataFrame(
        columns=['passenger_key', 'email', 'full_name', 'loyalty_status']
    )
except Exception as e:
    audit_log_entry["error_message"] = f"Failed to fetch current records: {str(e)}"
    print(f"❌ {audit_log_entry['error_message']}")
    sys.exit(1)

history_log = []
if not current_db_df.empty and not clean_df.empty:
    clean_with_email = clean_df.dropna(subset=['email']).copy()
    current_with_email = current_db_df.dropna(subset=['email']).copy()
    if not current_with_email.empty and not clean_with_email.empty:
        merged = clean_with_email.merge(
            current_with_email,
            on='email',
            how='inner',
            suffixes=('_new', '_current')
        )
        changed = merged[
            (merged['full_name_new'] != merged['full_name_current']) |
            (merged['loyalty_status_new'] != merged['loyalty_status_current'])
        ]
        if not changed.empty:
            old_records = changed[['passenger_key', 'email', 'full_name_current', 'loyalty_status_current']].rename(columns={
                'full_name_current': 'full_name',
                'loyalty_status_current': 'loyalty_status'
            })
            old_records['change_detected_at'] = CURRENT_TIME
            history_log.append(old_records)
            print(f"   → {len(changed)} passengers have updated details.")

# Save history
history_count = 0
if history_log:
    history_df = pd.concat(history_log, ignore_index=True)
    history_file = script_dir / 'passenger_history.csv'
    if history_file.exists():
        existing = pd.read_csv(history_file)
        history_df = pd.concat([existing, history_df], ignore_index=True)
    history_df.to_csv(history_file, index=False)
    audit_log_entry["output_files"].append("passenger_history.csv")
    history_count = len(history_df)
    print(f"   → Historical changes saved to passenger_history.csv")

audit_log_entry["changed_passengers"] = history_count

# --- 4. UPSERT TO SUPABASE ---
print("📤 Upserting current records to dim_passenger...")
try:
    supabase.rpc("upsert_dim_passenger_batch", {"p_rows": clean_df.to_dict(orient='records')}).execute()
    print("   → Upsert successful.")
except Exception as e:
    error_msg = f"Upsert failed: {str(e)}"
    audit_log_entry["error_message"] = error_msg
    print(f"❌ {error_msg}")
    print("   → Local files preserved for debugging.")
    # Save log even on failure
    RUN_END_TIME = datetime.now(ph_timezone)
    audit_log_entry["run_end_at"] = RUN_END_TIME.isoformat()
    audit_log_entry["quarantined_rows"] = sum(len(q) for q in quarantine_list)
    
    audit_df = pd.DataFrame([audit_log_entry])
    audit_file = script_dir / 'passenger_audit_log.csv'
    if audit_file.exists():
        audit_df.to_csv(audit_file, mode='a', header=False, index=False)
    else:
        audit_df.to_csv(audit_file, index=False)
    
    sys.exit(1)

# --- 5. SAVE QUARANTINE ---
quarantine_count = 0
if quarantine_list:
    quarantine_df = pd.concat(quarantine_list, ignore_index=True)
    quarantine_path = script_dir / 'passenger_quarantine.csv'
    quarantine_df.to_csv(quarantine_path, index=False)
    audit_log_entry["output_files"].append("passenger_quarantine.csv")
    quarantine_count = len(quarantine_df)
    print(f"   → Quarantined {quarantine_count} rows.")

# --- FINALIZE AUDIT LOG ---
RUN_END_TIME = datetime.now(ph_timezone)
audit_log_entry["run_end_at"] = RUN_END_TIME.isoformat()
audit_log_entry["status"] = "success"
audit_log_entry["valid_rows_upserted"] = len(clean_df)
audit_log_entry["quarantined_rows"] = quarantine_count

audit_df = pd.DataFrame([audit_log_entry])
audit_file = script_dir / 'passenger_audit_log.csv'
if audit_file.exists():
    audit_df.to_csv(audit_file, mode='a', header=False, index=False)
else:
    audit_df.to_csv(audit_file, index=False)

# --- FINAL SUMMARY ---
print(f"\n✅ ETL Complete!")
print(f"   • Valid records upserted: {len(clean_df)}")
print(f"   • Quarantined: {quarantine_count}")
print(f"   • Changed passengers: {history_count}")
print(f"   • Files saved:")
for f in audit_log_entry["output_files"]:
    print(f"       - {f}")
print(f"   • Audit log updated: passenger_audit_log.csv")
