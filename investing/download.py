import os
import io
import glob
import time
import argparse
import requests
import pandas as pd
import yfinance as yf
from datetime import datetime, timedelta
from collections import defaultdict

# Enforce clean target directory setup
DATA_DIR = "historic_data"
os.makedirs(DATA_DIR, exist_ok=True)
RANK_LIST_FILE = "nifty_500_market_cap_list.csv"
MIDCAP_LIST_FILE = "nifty_list.csv"
MIDCAP_FULL_FILE = "nifty_midcap_150.csv"

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


def refresh_midcap150_universe(list_file=MIDCAP_LIST_FILE, full_file=MIDCAP_FULL_FILE):
    """Fetches the latest NIFTY Midcap 150 constituents from NSE/NiftyIndices and updates nifty_list.csv."""
    urls = [
        "https://niftyindices.com/IndexConstituent/ind_niftymidcap150list.csv",
        "https://archives.nseindia.com/content/indices/ind_niftymidcap150list.csv",
    ]
    print("🔄 Checking for latest NIFTY Midcap 150 constituents...")
    text_data = None
    for url in urls:
        try:
            response = requests.get(url, headers=DEFAULT_HEADERS, timeout=10)
            response.raise_for_status()
            if "Symbol" in response.text or "SYMBOL" in response.text:
                text_data = response.text
                break
        except Exception as e:
            print(f"⚠️ Could not fetch {url}: {e}")

    if not text_data:
        print(f"⚠️ Could not refresh Midcap 150 online; keeping existing '{list_file}'.")
        return load_local_symbols(list_file)[0]

    try:
        df = pd.read_csv(io.StringIO(text_data.strip()))
        df.columns = df.columns.str.strip()
        sym_col = next((c for c in df.columns if c.lower() == "symbol"), None)
        if not sym_col:
            raise ValueError("Missing 'Symbol' column in downloaded Midcap 150 CSV.")

        new_symbols = sorted(list(set(
            str(s).strip().upper() for s in df[sym_col].dropna().tolist() if str(s).strip()
        )))
        if len(new_symbols) < 100:
            raise ValueError(f"Unexpectedly small Midcap 150 list ({len(new_symbols)} symbols).")

        old_symbols = set(load_local_symbols(list_file)[0]) if os.path.exists(list_file) else set()
        added = sorted(set(new_symbols) - old_symbols)
        removed = sorted(old_symbols - set(new_symbols))

        df.to_csv(full_file, index=False)
        pd.DataFrame({"Symbol": new_symbols}).to_csv(list_file, index=False)

        if not old_symbols:
            print(f"✅ Saved {len(new_symbols)} NIFTY Midcap 150 symbols to '{list_file}'.")
        elif added or removed:
            print(f"✅ Updated '{list_file}' ({len(new_symbols)} symbols): +{len(added)} added {added}, -{len(removed)} removed {removed}")
        else:
            print(f"✅ '{list_file}' is already up to date ({len(new_symbols)} symbols, no constituent changes).")
        return new_symbols
    except Exception as e:
        print(f"⚠️ Failed to parse Midcap 150 CSV ({e}); keeping existing '{list_file}'.")
        return load_local_symbols(list_file)[0]


def load_local_symbols(universe_file=None):
    """Fallback loader that gathers symbols from a universe CSV or local historic_data/ files."""
    symbols = set()
    name_map = {}

    candidate_files = [universe_file] if universe_file else ["nifty_list.csv", "nifty_midcap_150.csv"]
    for fpath in candidate_files:
        if fpath and os.path.exists(fpath):
            try:
                df = pd.read_csv(fpath)
                df.columns = df.columns.str.strip().str.title()
                col = "Symbol" if "Symbol" in df.columns else df.columns[0]
                for s in df[col].dropna():
                    sym = str(s).strip().upper()
                    if sym:
                        symbols.add(sym)
                if "Company Name" in df.columns and "Symbol" in df.columns:
                    for sym, name in zip(df["Symbol"].dropna(), df["Company Name"].dropna()):
                        name_map[str(sym).strip().upper()] = str(name).strip()
            except Exception:
                pass

    if not universe_file:
        for csv_path in glob.glob(os.path.join(DATA_DIR, "*.csv")):
            sym = os.path.splitext(os.path.basename(csv_path))[0].strip().upper()
            if sym:
                symbols.add(sym)

    return sorted(symbols), name_map


def get_nifty500_tickers_live():
    """Dynamically fetches the NIFTY 500 list from official sources, falling back to local symbols."""
    urls = [
        "https://niftyindices.com/IndexConstituent/ind_nifty500list.csv",
        "https://archives.nseindia.com/content/indices/ind_nifty500list.csv",
    ]
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept": "text/csv,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }

    print("📥 Step 1: Downloading live NIFTY 500 roster...")
    text_data = None
    for url in urls:
        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()
            if "Symbol" in response.text or "SYMBOL" in response.text:
                text_data = response.text
                break
        except Exception as e:
            print(f"⚠️ Could not fetch {url}: {e}")

    if text_data:
        try:
            df = pd.read_csv(io.StringIO(text_data.strip()))
            df.columns = df.columns.str.strip().str.title()
            if "Symbol" in df.columns:
                name_col = "Company Name" if "Company Name" in df.columns else "Companyname"
                name_map = {}
                if name_col in df.columns:
                    name_map = pd.Series(
                        df[name_col].values,
                        index=df["Symbol"].astype(str).str.strip().str.upper(),
                    ).to_dict()
                symbols = [
                    str(sym).strip().upper()
                    for sym in df["Symbol"].dropna().tolist()
                    if str(sym).strip()
                ]
                return sorted(list(set(symbols))), name_map
        except Exception as e:
            print(f"⚠️ Failed to parse live NIFTY 500 CSV: {e}")

    print("⚠️ Falling back to local ticker list & historic_data/ files...")
    symbols, name_map = load_local_symbols()
    if not symbols:
        raise RuntimeError("No live or local stock symbols could be loaded.")
    return symbols, name_map


def _normalize_yf_symbol(symbol):
    return "LTM" if symbol == "LTIM" else symbol


def _save_merged_csv(csv_path, new_data, existing_df):
    if new_data is None or new_data.empty:
        return False

    new_data = new_data.dropna(subset=["Close"])
    if new_data.empty:
        return False

    new_data = new_data[["Close", "Volume"]].copy()
    new_data.index = pd.to_datetime(new_data.index).tz_localize(None)
    new_data.index.name = "Date"

    if not existing_df.empty:
        if isinstance(existing_df.columns, pd.MultiIndex):
            existing_df.columns = existing_df.columns.get_level_values(0)
        existing_clean = existing_df[["Close", "Volume"]].copy()
        existing_clean.index = pd.to_datetime(existing_clean.index).tz_localize(None)
        existing_clean.index.name = "Date"
        combined_df = new_data.combine_first(existing_clean)
    else:
        combined_df = new_data

    combined_df = combined_df.sort_index()
    combined_df = combined_df[~combined_df.index.duplicated(keep="last")]
    combined_df.to_csv(csv_path)
    return True


def update_historical_data_batched(symbols, default_start="2020-01-01", batch_size=50):
    """Fetches missing ranges up to today (inclusive) in batches and updates historic_data/ CSVs."""
    today_str = datetime.today().strftime("%Y-%m-%d")
    # yfinance 'end' is exclusive, so use tomorrow to include today's close
    end_str = (datetime.today() + timedelta(days=1)).strftime("%Y-%m-%d")

    existing_cache = {}
    start_groups = defaultdict(list)
    skipped = 0

    for symbol in symbols:
        file_sym = _normalize_yf_symbol(symbol)
        csv_path = os.path.join(DATA_DIR, f"{file_sym}.csv")
        existing_df = pd.DataFrame()
        start_date = default_start

        if os.path.exists(csv_path):
            try:
                existing_df = pd.read_csv(csv_path, parse_dates=["Date"], index_col="Date")
                if not existing_df.empty:
                    last_recorded_date = existing_df.index.max()
                    start_date = last_recorded_date.strftime("%Y-%m-%d")
                    if start_date >= today_str:
                        skipped += 1
                        continue
            except Exception:
                existing_df = pd.DataFrame()

        existing_cache[file_sym] = (csv_path, existing_df)
        start_groups[start_date].append(file_sym)

    to_update = sum(len(v) for v in start_groups.values())
    print(f"🚀 Updating {to_update} stocks (skipped {skipped} already up-to-date) through {today_str}...")

    updated_count = 0
    failed_count = 0

    for start_date, sym_list in sorted(start_groups.items()):
        for i in range(0, len(sym_list), batch_size):
            batch = sym_list[i : i + batch_size]
            tickers = [f"{s}.NS" for s in batch]
            try:
                raw = yf.download(
                    tickers,
                    start=start_date,
                    end=end_str,
                    auto_adjust=False,
                    group_by="ticker",
                    progress=False,
                    threads=True,
                )
            except Exception as e:
                print(f"❌ Batch download error ({start_date}, {len(batch)} tickers): {e}")
                failed_count += len(batch)
                continue

            if raw is None or raw.empty:
                continue

            for sym, ticker_ns in zip(batch, tickers):
                csv_path, existing_df = existing_cache[sym]
                try:
                    if len(batch) == 1:
                        sub = raw
                        if isinstance(sub.columns, pd.MultiIndex):
                            if ticker_ns in sub.columns.get_level_values(0):
                                sub = sub[ticker_ns]
                            else:
                                sub.columns = sub.columns.get_level_values(0)
                    else:
                        if isinstance(raw.columns, pd.MultiIndex) and ticker_ns in raw.columns.get_level_values(0):
                            sub = raw[ticker_ns]
                        else:
                            continue

                    if _save_merged_csv(csv_path, sub, existing_df):
                        updated_count += 1
                except Exception as e:
                    print(f"❌ Failed saving {sym}: {e}")
                    failed_count += 1

            time.sleep(0.2)

    print(f"🎉 Step 1 Complete: Updated {updated_count} CSV files ({failed_count} failed).")


def extract_and_generate_sorted_mcap_list(symbols, name_map):
    """Reads local updated CSV files, fetches shares outstanding, and exports sorted market cap CSV."""
    print("\n📊 Step 2: Building Sorted Market Cap list...")
    today_str = datetime.today().strftime("%Y-%m-%d")
    start_year_str = f"{datetime.today().year}-01-01"
    mcap_list = []
    total_symbols = len(symbols)

    for idx, symbol in enumerate(symbols, 1):
        file_sym = _normalize_yf_symbol(symbol)
        csv_path = os.path.join(DATA_DIR, f"{file_sym}.csv")
        ticker_ns = f"{file_sym}.NS"

        try:
            df = pd.read_csv(csv_path, parse_dates=["Date"], index_col="Date")
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(0)

            close_p = float(df["Close"].dropna().iloc[-1])

            ticker_obj = yf.Ticker(ticker_ns)
            shares_df = ticker_obj.get_shares_full(start=start_year_str, end=today_str)
            shares = (
                shares_df.iloc[-1]
                if shares_df is not None and not shares_df.empty
                else ticker_obj.info.get("sharesOutstanding", 0)
            )

            company_name = name_map.get(symbol, symbol)

            if shares and shares > 0:
                calculated_mcap = close_p * float(shares)
                mcap_in_crores = calculated_mcap / 10000000.0
                mcap_list.append({
                    "Stock": company_name,
                    "Ticker": symbol,
                    "Market Cap (₹ Crores)": round(mcap_in_crores, 2),
                })
            else:
                mcap_list.append({"Stock": company_name, "Ticker": symbol, "Market Cap (₹ Crores)": 0.0})
        except Exception:
            company_name = name_map.get(symbol, symbol)
            mcap_list.append({"Stock": company_name, "Ticker": symbol, "Market Cap (₹ Crores)": 0.0})

        if idx % 100 == 0 or idx == total_symbols:
            print(f"   Calculated Market Caps: {idx}/{total_symbols} stocks processed...")

    mcap_df = pd.DataFrame(mcap_list)
    mcap_df = mcap_df.sort_values(by="Market Cap (₹ Crores)", ascending=False)
    mcap_df = mcap_df[["Stock", "Ticker", "Market Cap (₹ Crores)"]]
    mcap_df.to_csv(RANK_LIST_FILE, index=False)
    print(f"\n📝 Success! Ranked list saved to: '{RANK_LIST_FILE}'")


def run_pipeline(universe_file=None, skip_mcap=False, refresh_midcap=True):
    try:
        midcap_symbols = []
        if refresh_midcap:
            midcap_symbols = refresh_midcap150_universe()

        if universe_file:
            symbols, name_map = load_local_symbols(universe_file)
            print(f"📋 Loaded {len(symbols)} symbols from '{universe_file}'.")
        else:
            symbols, name_map = get_nifty500_tickers_live()
            if midcap_symbols:
                symbols = sorted(list(set(symbols) | set(midcap_symbols)))

        update_historical_data_batched(symbols)

        if not skip_mcap:
            extract_and_generate_sorted_mcap_list(symbols, name_map)
        else:
            print("⏭️ Skipping market cap extraction (--skip_mcap).")

        print("\n✅ All done! Local database is synced.")
    except Exception as error:
        print(f"💥 Pipeline Interrupted: {error}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Download/update historical NSE stock data.")
    parser.add_argument("--universe_file", type=str, default=None, help="Optional CSV of tickers to update")
    parser.add_argument("--skip_mcap", action="store_true", help="Skip slow market-cap lookup step")
    parser.add_argument("--no_refresh_universe", action="store_true", help="Skip refreshing nifty_list.csv from NSE")
    args = parser.parse_args()
    run_pipeline(
        universe_file=args.universe_file,
        skip_mcap=args.skip_mcap,
        refresh_midcap=not args.no_refresh_universe,
    )
