import os
import csv
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import yfinance as yf
from flask import Flask, jsonify, request, render_template_string
from flask_cors import CORS

app = Flask(__name__)
app.secret_key = "alpha_secret_key"
CORS(app)

INDEX_STOCKS = {
    "Nifty 50": [
        {"name": "TCS", "symbol": "TCS.NS", "bse": "532540", "cap": "Large Cap"},
        {"name": "RELIANCE", "symbol": "RELIANCE.NS", "bse": "500325", "cap": "Large Cap"},
        {"name": "INFY", "symbol": "INFY.NS", "bse": "500209", "cap": "Large Cap"},
        {"name": "SBIN", "symbol": "SBIN.NS", "bse": "500112", "cap": "Large Cap"},
        {"name": "TATAMOTORS", "symbol": "TATAMOTORS.NS", "bse": "500570", "cap": "Large Cap"},
        {"name": "HDFCBANK", "symbol": "HDFCBANK.NS", "bse": "500180", "cap": "Large Cap"},
        {"name": "ICICIBANK", "symbol": "ICICIBANK.NS", "bse": "532174", "cap": "Large Cap"},
        {"name": "BHARTIARTL", "symbol": "BHARTIARTL.NS", "bse": "532454", "cap": "Large Cap"},
        {"name": "ITC", "symbol": "ITC.NS", "bse": "500875", "cap": "Large Cap"},
        {"name": "LT", "symbol": "LT.NS", "bse": "500510", "cap": "Large Cap"},
    ],
    "Nifty 100": [
        {"name": "ADANIPOWER", "symbol": "ADANIPOWER.NS", "bse": "533096", "cap": "Large Cap"},
        {"name": "IRFC", "symbol": "IRFC.NS", "bse": "543257", "cap": "Large Cap"},
        {"name": "VEDL", "symbol": "VEDL.NS", "bse": "500295", "cap": "Large Cap"},
        {"name": "HAL", "symbol": "HAL.NS", "bse": "543846", "cap": "Large Cap"},
        {"name": "ZOMATO", "symbol": "ZOMATO.NS", "bse": "543320", "cap": "Large Cap"},
    ],
    "Nifty 200": [
        {"name": "FEDERALBNK", "symbol": "FEDERALBNK.NS", "bse": "500469", "cap": "Mid Cap"},
        {"name": "KPITTECH", "symbol": "KPITTECH.NS", "bse": "542651", "cap": "Mid Cap"},
        {"name": "RAILTEL", "symbol": "RAILTEL.NS", "bse": "543265", "cap": "Small Cap"},
        {"name": "PAYTM", "symbol": "PAYTM.NS", "bse": "543396", "cap": "Mid Cap"},
        {"name": "POLICYBZR", "symbol": "POLICYBZR.NS", "bse": "543390", "cap": "Mid Cap"},
    ],
    "Nifty 500": [
        {"name": "ELECON", "symbol": "ELECON.NS", "bse": "505700", "cap": "Small Cap"},
        {"name": "SUZLON", "symbol": "SUZLON.NS", "bse": "532667", "cap": "Small Cap"},
        {"name": "IRCON", "symbol": "IRCON.NS", "bse": "541956", "cap": "Small Cap"},
        {"name": "RVNL", "symbol": "RVNL.NS", "bse": "542649", "cap": "Mid Cap"},
        {"name": "NBCC", "symbol": "NBCC.NS", "bse": "534309", "cap": "Small Cap"},
    ],
    "Nifty Smallcap 50": [
        {"name": "ELECON", "symbol": "ELECON.NS", "bse": "505700", "cap": "Small Cap"},
        {"name": "RAILTEL", "symbol": "RAILTEL.NS", "bse": "543265", "cap": "Small Cap"},
        {"name": "SUZLON", "symbol": "SUZLON.NS", "bse": "532667", "cap": "Small Cap"},
        {"name": "IRCON", "symbol": "IRCON.NS", "bse": "541956", "cap": "Small Cap"},
    ],
    "Nifty Smallcap 100": [
        {"name": "ELECON", "symbol": "ELECON.NS", "bse": "505700", "cap": "Small Cap"},
        {"name": "RAILTEL", "symbol": "RAILTEL.NS", "bse": "543265", "cap": "Small Cap"},
        {"name": "NBCC", "symbol": "NBCC.NS", "bse": "534309", "cap": "Small Cap"},
        {"name": "HUDCO", "symbol": "HUDCO.NS", "bse": "540530", "cap": "Small Cap"},
    ],
    "Nifty Smallcap 250": [
        {"name": "ELECON", "symbol": "ELECON.NS", "bse": "505700", "cap": "Small Cap"},
        {"name": "RAILTEL", "symbol": "RAILTEL.NS", "bse": "543265", "cap": "Small Cap"},
        {"name": "HUDCO", "symbol": "HUDCO.NS", "bse": "540530", "cap": "Small Cap"},
        {"name": "SJVN", "symbol": "SJVN.NS", "bse": "533206", "cap": "Small Cap"},
    ],
    "Nifty MidSmallcap 400": [
        {"name": "KPITTECH", "symbol": "KPITTECH.NS", "bse": "542651", "cap": "Mid Cap"},
        {"name": "FEDERALBNK", "symbol": "FEDERALBNK.NS", "bse": "500469", "cap": "Mid Cap"},
        {"name": "RVNL", "symbol": "RVNL.NS", "bse": "542649", "cap": "Mid Cap"},
        {"name": "ELECON", "symbol": "ELECON.NS", "bse": "505700", "cap": "Small Cap"},
    ],
}

CSV_FILE = "nifty_indices.csv"
if os.path.exists(CSV_FILE):
    with open(CSV_FILE, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            idx_name = (row.get("index_name") or "").strip()
            sym = (row.get("symbol") or "").strip()
            if idx_name and sym:
                INDEX_STOCKS.setdefault(idx_name, []).append({
                    "name": (row.get("name") or sym.replace(".NS", "")).strip(),
                    "symbol": sym,
                    "bse": (row.get("bse") or "").strip(),
                    "cap": (row.get("cap") or "All Cap").strip(),
                })

CACHE_BY_INDEX = {}
LAST_UPDATED = "Initializing..."
USER_SETTINGS = {"email": "", "theme": "dark", "alerts": True}

def calculate_score(pe, de, roe, change_pct):
    score = 50
    if pe is not None and pe > 0:
        if pe <= 15:
            score += 20
        elif pe <= 25:
            score += 14
        elif pe <= 40:
            score += 7
    if roe is not None:
        if roe >= 25:
            score += 20
        elif roe >= 15:
            score += 14
        elif roe >= 10:
            score += 7
    if de is not None:
        if de <= 0.2:
            score += 10
        elif de <= 0.8:
            score += 5
    if change_pct > 0:
        score += 3
    return min(max(int(score), 10), 99)

def fetch_single_stock(item, index_name):
    try:
        ticker = yf.Ticker(item["symbol"])
        info = ticker.info or {}
        hist = ticker.history(period="7d")

        price = info.get("currentPrice") or info.get("regularMarketPrice")
        prev_close = info.get("previousClose") or info.get("regularMarketPreviousClose")

        if price is None and not hist.empty:
            price = float(hist["Close"].iloc[-1])
        if prev_close is None and len(hist) >= 2:
            prev_close = float(hist["Close"].iloc[-2])

        price = round(float(price), 2) if price else 0.0
        change_pct = round(((price - prev_close) / prev_close) * 100, 2) if (price and prev_close) else 0.0

        pe = info.get("trailingPE") or info.get("forwardPE")
        pe = round(float(pe), 1) if pe else None

        de_raw = info.get("debtToEquity")
        de = round(float(de_raw) / 100.0, 2) if de_raw is not None else None

        roe_raw = info.get("returnOnEquity")
        roe = round(float(roe_raw) * 100.0, 1) if roe_raw is not None else None

        trend = [round(float(x), 2) for x in hist["Close"].tolist()] if not hist.empty else [price]

        most_recent_q = info.get("mostRecentQuarter")
        report_tag = "Live Auto-Sync"
        if most_recent_q:
            report_tag = "Qtr: " + time.strftime("%b %Y", time.gmtime(most_recent_q))

        score = calculate_score(pe, de, roe, change_pct)

        return {
            "index": index_name,
            "name": item["name"],
            "symbol": item["symbol"],
            "bse": item["bse"],
            "cap": item["cap"],
            "price": price,
            "change": change_pct,
            "trend": trend,
            "score": score,
            "pe": pe,
            "de": de,
            "roe": roe,
            "report_tag": report_tag,
        }
    except Exception as e:
        print(f"[WARN] {item['symbol']} fetch error: {e}")
        return None

def fetch_index_data(index_name):
    global LAST_UPDATED
    items = INDEX_STOCKS.get(index_name, [])
    results = []
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(fetch_single_stock, it, index_name) for it in items]
        for fut in as_completed(futures):
            data = fut.result()
            if data:
                results.append(data)

    results.sort(key=lambda x: x["score"], reverse=True)
    for idx, r in enumerate(results, start=1):
        r["rank"] = idx

    CACHE_BY_INDEX[index_name] = results
    LAST_UPDATED = time.strftime("%d %b %Y, %I:%M:%S %p")
    print(f"[OK] {index_name} updated -> {LAST_UPDATED} ({len(results)} stocks)")
    return results

def background_updater():
    while True:
        for idx_name in list(INDEX_STOCKS.keys()):
            fetch_index_data(idx_name)
        time.sleep(300)

@app.route("/")
def home():
    with open("index.html", "r", encoding="utf-8") as f:
        return render_template_string(f.read())

@app.route("/api/indices")
def api_indices():
    return jsonify({"indices": list(INDEX_STOCKS.keys())})

@app.route("/api/stocks")
def api_stocks():
    index_name = request.args.get("index", "Nifty 50")
    if index_name not in INDEX_STOCKS:
        index_name = "Nifty 50"

    cap = request.args.get("cap", "All").lower()
    search = request.args.get("search", "").strip().lower()
    min_pe = request.args.get("min_pe", type=float)
    max_pe = request.args.get("max_pe", type=float)
    min_roe = request.args.get("min_roe", type=float)
    max_roe = request.args.get("max_roe", type=float)
    max_de = request.args.get("max_de", type=float)
    min_score = request.args.get("min_score", type=float)
    force_refresh = request.args.get("refresh", "0") == "1"

    if force_refresh or index_name not in CACHE_BY_INDEX:
        fetch_index_data(index_name)

    source_list = CACHE_BY_INDEX.get(index_name, [])
    filtered = []
    for s in source_list:
        if cap != "all" and s["cap"].lower() != cap:
            continue
        if search and (
            search not in s["name"].lower()
            and search not in s["symbol"].lower()
            and search not in s["bse"]
        ):
            continue
        if min_pe is not None and (s["pe"] is None or s["pe"] < min_pe):
            continue
        if max_pe is not None and (s["pe"] is None or s["pe"] > max_pe):
            continue
        if min_roe is not None and (s["roe"] is None or s["roe"] < min_roe):
            continue
        if max_roe is not None and (s["roe"] is None or s["roe"] > max_roe):
            continue
        if max_de is not None and (s["de"] is None or s["de"] > max_de):
            continue
        if min_score is not None and s["score"] < min_score:
            continue
        filtered.append(s)

    return jsonify({
        "index": index_name,
        "last_updated": LAST_UPDATED,
        "count": len(filtered),
        "stocks": filtered,
    })

@app.route("/api/settings", methods=["GET", "POST"])
def api_settings():
    global USER_SETTINGS
    if request.method == "POST":
        data = request.json or {}
        USER_SETTINGS.update({
            "email": (data.get("email") or "").strip(),
            "theme": data.get("theme") or USER_SETTINGS["theme"],
            "alerts": bool(data.get("alerts", USER_SETTINGS["alerts"])),
        })
        return jsonify({"status": "success", "settings": USER_SETTINGS})
    return jsonify(USER_SETTINGS)

if __name__ == "__main__":
    t = threading.Thread(target=background_updater, daemon=True)
    t.start()
    app.run(host="0.0.0.0", port=5000, debug=False)