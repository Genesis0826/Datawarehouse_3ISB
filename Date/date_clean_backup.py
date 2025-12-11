# -----------------------------------------------------------
# DIMENSION ETL: dim_date (FINAL - WITH TIMEZONE, DERIVED KEY, QUARANTINE_AT, JSON SAFE)
# -----------------------------------------------------------

import pandas as pd
import numpy as np
import os
import sys
from datetime import datetime
from supabase import create_client
from dotenv import load_dotenv

load_dotenv()

# -----------------------------------------------------------
# Helpers
# -----------------------------------------------------------

def parse_date_safe(x):
    """Convert input to naive date in Asia/Manila timezone; return NaT if invalid."""
    try:
        dt = pd.to_datetime(x, errors="coerce")
        if pd.isna(dt):
            return pd.NaT
        # Localize naive to Manila, convert aware to Manila
        if dt.tz is None:
            dt = dt.tz_localize("Asia/Manila")
        else:
            dt = dt.tz_convert("Asia/Manila")
        return dt.date()
    except Exception:
        return pd.NaT


def upload_to_supabase(df):
    if df.empty:
        print("⚠️ No rows to upload.")
        return

    supabase_url = os.getenv("SUPABASE_URL")
    supabase_key = os.getenv("SUPABASE_SERVICE_KEY")

    if not supabase_url or not supabase_key:
        raise ValueError("❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY")

    supabase = create_client(supabase_url, supabase_key)

    # Ensure table exists
    supabase.rpc("create_dim_date_if_not_exists").execute()

    try:
        # Prepare a copy for safe mutation
        df_upload = df.copy()

        # Convert date objects to ISO strings (JSON serializable)
        if "full_date" in df_upload.columns:
            df_upload["full_date"] = df_upload["full_date"].apply(
                lambda d: d.isoformat() if pd.notna(d) else None
            )

        # Replace NaN/None consistently
        df_upload = df_upload.where(pd.notnull(df_upload), None)
        records = df_upload.to_dict(orient="records")

        supabase.rpc("upsert_dim_date_batch", {"p_rows": records}).execute()
        print(f"✅ Uploaded {len(records)} rows to dim_date")
    except Exception as e:
        print("❌ Failed to upload:", e)
        raise


def append_to_csv(df, filename):
    if df.empty:
        return
    df.to_csv(
        filename,
        mode="a" if os.path.isfile(filename) else "w",
        header=not os.path.isfile(filename),
        index=False
    )


def normalize_colname(name: str) -> str:
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


def pick_column(df, candidates):
    norm_map = {normalize_colname(c): c for c in df.columns}
    for cand in candidates:
        key = normalize_colname(cand)
        if key in norm_map:
            return norm_map[key]
    return None


# -----------------------------------------------------------
# MAIN ETL
# -----------------------------------------------------------

def clean_date_dimension(
    input_file=None,
    clean_file="dim_date_clean.csv",
    quarantine_file="dim_date_quarantine.csv",
    history_file="dim_date_history.csv",
    upload_to_db=True
):
    current_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    if not input_file or not os.path.isfile(input_file):
        raise FileNotFoundError(f"❌ Input file not found: {input_file}")

    print("📥 Extracting date data...")
    df = pd.read_csv(input_file, dtype=str, keep_default_na=False)

    quarantine_list = []

    # -------------------------------------------------------
    # Normalize column names (prefer full_date; fallback to date_key -> derive)
    # -------------------------------------------------------
    full_date_col = pick_column(df, ["full_date", "fulldate", "full date", "date"])
    date_key_col = pick_column(df, ["date_key", "datekey"])

    if full_date_col:
        df.rename(columns={full_date_col: "full_date"}, inplace=True)
    else:
        df["full_date"] = None

    if date_key_col and df["full_date"].isna().all():
        def key_to_date(val):
            try:
                s = str(int(val))
                if len(s) == 8:
                    return datetime.strptime(s, "%Y%m%d").date()
            except Exception:
                return pd.NaT
            return pd.NaT
        derived = df[date_key_col].apply(key_to_date)
        df["full_date"] = df["full_date"].where(df["full_date"].notna(), derived)

    # -------------------------------------------------------
    # Parse and validate full_date (with timezone)
    # -------------------------------------------------------
    df["full_date"] = df["full_date"].apply(parse_date_safe)

    invalid_mask = df["full_date"].isna()
    if invalid_mask.any():
        bad = df[invalid_mask].copy()
        bad["quarantine_reason"] = "Invalid or unparsable full_date"
        bad["quarantine_at"] = current_timestamp
        bad["source_file"] = input_file
        quarantine_list.append(bad)
        df = df[~invalid_mask]
        print(f"🚫 Quarantined {len(bad)} invalid rows.")

    if df.empty:
        print("⚠️ No valid dates remain after cleaning.")
        clean_df = pd.DataFrame()
        if quarantine_list:
            quarantine_df = pd.concat(quarantine_list, ignore_index=True)
            append_to_csv(quarantine_df, quarantine_file)
        else:
            quarantine_df = pd.DataFrame()
        return clean_df, quarantine_df

    # -------------------------------------------------------
    # Derive all fields from clean full_date
    # -------------------------------------------------------
    working = pd.DataFrame()
    working["full_date"] = df["full_date"]
    working["date_key"] = df["full_date"].apply(lambda d: int(d.strftime("%Y%m%d")))
    working["day_of_month"] = df["full_date"].apply(lambda d: d.day)
    working["day_name"] = df["full_date"].apply(lambda d: d.strftime("%A"))
    working["day_of_week"] = df["full_date"].apply(lambda d: d.isoweekday())  # Monday=1
    working["month"] = df["full_date"].apply(lambda d: d.month)
    working["month_name"] = df["full_date"].apply(lambda d: d.strftime("%B"))
    working["quarter"] = df["full_date"].apply(lambda d: (d.month - 1) // 3 + 1)
    working["semi_annual"] = df["full_date"].apply(lambda d: 1 if d.month <= 6 else 2)
    working["year"] = df["full_date"].apply(lambda d: d.year)

    # -------------------------------------------------------
    # Deduplicate by date_key
    # -------------------------------------------------------
    dupe_mask = working.duplicated(subset=["date_key"], keep="last")
    if dupe_mask.any():
        dups = working[dupe_mask].copy()
        dups["quarantine_reason"] = "Duplicate date_key after derivation"
        dups["quarantine_at"] = current_timestamp
        dups["source_file"] = input_file
        quarantine_list.append(dups)
        working = working[~dupe_mask]
        print(f"🗑️ Removed {len(dups)} duplicate rows.")

    # -------------------------------------------------------
    # Fetch existing data from Supabase (for history tracking)
    # -------------------------------------------------------
    existing_map = {}
    if upload_to_db:
        try:
            supabase = create_client(
                os.getenv("SUPABASE_URL"),
                os.getenv("SUPABASE_SERVICE_KEY")
            )
            supabase.rpc("create_dim_date_if_not_exists").execute()
            resp = supabase.table("dim_date").select("*").execute()
            existing_map = {r["date_key"]: r for r in (resp.data or [])}
            print(f"🔍 Loaded {len(existing_map)} existing rows.")
        except Exception as e:
            print("⚠️ Supabase fetch failed:", e)

    # -------------------------------------------------------
    # Determine rows to upsert + build history
    # -------------------------------------------------------
    rows_to_upsert = []
    history_rows = []

    for _, row in working.iterrows():
        key = row["date_key"]
        new = row.to_dict()

        if key in existing_map:
            old = existing_map[key]
            # Compare only fields that exist in both
            changed = False
            for col in new:
                if col in old:
                    if str(new[col]) != str(old[col]):
                        changed = True
                        break
            if changed:
                history_rows.append({
                    **old,
                    "date_updated": current_timestamp,
                    "source_file": input_file
                })
                rows_to_upsert.append(new)
        else:
            rows_to_upsert.append(new)

    clean_df = pd.DataFrame(rows_to_upsert)

    # -------------------------------------------------------
    # Final column order
    # -------------------------------------------------------
    if not clean_df.empty:
        clean_df = clean_df[[
            "date_key",
            "full_date",
            "day_of_month",
            "day_name",
            "day_of_week",
            "month",
            "month_name",
            "quarter",
            "semi_annual",
            "year"
        ]]

    # -------------------------------------------------------
    # Save outputs
    # -------------------------------------------------------
    append_to_csv(clean_df, clean_file)

    if quarantine_list:
        quarantine_df = pd.concat(quarantine_list, ignore_index=True)
        # Ensure quarantine has all expected columns (for consistency)
        for col in clean_df.columns:
            if col not in quarantine_df.columns:
                quarantine_df[col] = pd.NA
        append_to_csv(quarantine_df, quarantine_file)
    else:
        quarantine_df = pd.DataFrame()

    if history_rows:
        history_df = pd.DataFrame(history_rows)
        append_to_csv(history_df, history_file)
        print(f"📜 Logged {len(history_df)} history rows.")

    print(f"✅ Clean rows ready: {len(clean_df)}")
    print(f"🚫 Total quarantined: {sum(len(x) for x in quarantine_list)}")

    # Upload if enabled
    if upload_to_db and not clean_df.empty:
        upload_to_supabase(clean_df)

    return clean_df, quarantine_df


if __name__ == "__main__":
    input_arg = sys.argv[1] if len(sys.argv) > 1 else None
    if not input_arg:
        print("❌ No input CSV provided (pass path as first argument).")
        sys.exit(1)
    clean_date_dimension(input_file=input_arg)
