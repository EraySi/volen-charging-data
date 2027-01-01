#!/usr/bin/env python3
"""
Volen EV Charging Data — Daily Multi-Source Sync Pipeline
Runs once a day via GitHub Actions (07:30 TR / 04:30 UTC) and publishes
normalized, deduplicated, price-enriched Turkey charging station JSON files
under docs/api/ for GitHub Pages CDN consumption.

Tariff Priority Chain (freshest official sources ALWAYS win; il/*.json & tariffs.json match 100%):
  1. Direct official operator APIs/pages (Astor Echargo API, CheckPoint, ZES, Ovolt)
  2. autopedya.com.tr/data/sarj-fiyatlari.json (26 major operators crawled daily at 07:00 TR from official pages)
  3. enucuzsarj.com/operatorler (Tesla SC, Sharz.net, Eşarj, Voltrun, etc.)
  4. sarjfiyatlari.com.tr/guncel-sarj-fiyatlari (52 mid-size operators)
  5. eŞarjRadar Open API (EPDK long-tail fallback for ~100 remaining small/local operators)
  6. Previous day's tariffs.json ONLY for brands still null
"""

import concurrent.futures
import datetime
import html as html_lib
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API_DIR = os.path.join(ROOT_DIR, "docs", "api")
IL_DIR = os.path.join(API_DIR, "il")
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"


def http_get(url, data=None, headers=None, timeout=20):
    h = {
        "User-Agent": UA,
        "Accept": "application/json, text/html, */*",
        "Accept-Language": "tr-TR,tr;q=0.9,en;q=0.8",
    }
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", errors="ignore")


def tr_lower(value):
    if not value:
        return ""
    return value.replace("İ", "i").replace("I", "ı").lower().strip()


def format_fallback_operator(raw):
    stripped = re.sub(
        r"\b(anonim şirketi|limited şirketi|a\.ş\.|ltd\.?\s*şti\.?|sanayi ve ticaret|san\.?\s*ve\s*tic\.?|ticaret|sanayi|elektrikli araç şarj hizmetleri|şarj hizmetleri|enerji yatırımları|akıllı çözümler|car rental)\b",
        " ",
        raw,
        flags=re.IGNORECASE,
    )
    stripped = re.sub(r"\s+", " ", stripped).strip() or raw.strip()
    words = stripped.split(" ")[:2]
    out = []
    for w in words:
        if len(w) <= 3 and w == w.upper():
            out.append(w)
        else:
            lw = tr_lower(w)
            out.append(lw[:1].upper() + lw[1:] if lw else w)
    return " ".join(out)


def normalize_operator(raw_op, fallback_name=""):
    source = (raw_op or fallback_name or "").strip()
    text = tr_lower(source)
    if not text:
        return "Diğer"

    rules = [
        ("ZES", ["zes", "zorlu"]),
        ("Trugo", ["trugo", "togg"]),
        ("Eşarj", ["eşarj", "esarj", "enerjisa"]),
        ("Sepaş", ["sepaş", "sepas"]),
        ("Astor", ["astor"]),
        ("Tesla SC", ["tesla"]),
        ("Shell Recharge", ["shell"]),
        ("Voltrun", ["voltrun"]),
        ("WAT Mobilite", ["wat"]),
        ("EnYakıt", ["en yakıt", "enyakıt", "enyakit"]),
        ("Aksa", ["aksa"]),
        ("Ovolt", ["ovolt"]),
        ("Oncharge", ["oncharge"]),
        ("OtoPriz", ["otopriz"]),
        ("Otojet", ["otojet"]),
        ("Beefull", ["beefull"]),
        ("5 Şarj", ["5 şarj", "5 sarj", "borusan"]),
        ("Sharz", ["sharz"]),
        ("Toger", ["toger"]),
        ("D-Charge", ["d-charge", "dcharge"]),
        ("Tunçmatik", ["tunçmatik", "tuncmatik"]),
        ("Petrol Ofisi", ["petrol ofisi", "e-power"]),
        ("Lumicle", ["lumicle"]),
        ("PowerŞarj", ["powerşarj", "powersarj", "power elektronik"]),
        ("Tora Şarj", ["tora"]),
        ("ŞarjOn", ["şarjon", "sarjon"]),
        ("GioEV", ["gioev"]),
        ("Mehmetçik", ["mehmetçik", "mehmetcik"]),
        ("Bölgem", ["bölgem", "bolgem"]),
        ("Tedy", ["gotedygo", "tedy"]),
        ("Zeplin", ["zeplin"]),
        ("Miggo", ["miggo", "migros"]),
        ("Neva Şarj", ["neva"]),
        ("Efish", ["efish"]),
        ("K-Şarj", ["k-şarj", "k-sarj"]),
        ("OtoWatt", ["otowatt"]),
        ("Plug&Drive", ["plug&drive", "plug & drive", "pgd"]),
        ("TÜVTÜRK", ["tüvtürk", "tuvturk"]),
        ("RHG Enertürk", ["rhg", "enertürk", "enerturk"]),
        ("SolarŞarj", ["solarşarj", "solarsarj"]),
        ("CheckPoint", ["checkpoint"]),
        ("Elaris", ["elaris"]),
        ("Epsis", ["epsis", "epsıs"]),
        ("Voltgo", ["voltgo"]),
        ("360° Enerji", ["360°", "360 enerji"]),
        ("Obişarj", ["obişarj", "obisarj"]),
        ("Multiforce", ["multiforce"]),
        ("CV Charging", ["cv charging"]),
        ("Vale", ["vale şarj", "vale sarj", "vale"]),
        ("FixCharge", ["fixcharge"]),
        ("Hızzlan Charge", ["hızzlan", "hizzlan", "n'drive"]),
        ("Şarj Mahal", ["şarj mahal", "sarj mahal", "charge mahal"]),
    ]
    for canonical, patterns in rules:
        for p in patterns:
            if p in text:
                return canonical
    return format_fallback_operator(source)


def haversine_m(lat1, lon1, lat2, lon2):
    R = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(min(1.0, math.sqrt(a)))


def parse_price_range(cell):
    nums = re.findall(r"(\d+[.,]\d+)", cell or "")
    vals = []
    for n in nums:
        v = float(n.replace(",", "."))
        if 0 < v < 100:
            vals.append(v)
    if not vals:
        return None, None
    return min(vals), max(vals)


def load_previous_tariffs():
    path = os.path.join(API_DIR, "tariffs.json")
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fp:
            doc = json.load(fp)
        return doc.get("tariffs", {})
    except Exception:
        return {}


# --- PRIORITY 1: DIRECT OFFICIAL OPERATOR TARIFF SOURCES ---

def fetch_official_astor():
    """Official Astor Şarj live tariff API used by astorsarj.com.tr."""
    body = http_get(
        "https://map-api.echargo.com/api/app/tariff/summary",
        headers={
            "Origin": "https://astorsarj.com.tr",
            "Referer": "https://astorsarj.com.tr/",
            "X-Requested-With": "XMLHttpRequest",
        },
        timeout=15,
    )
    doc = json.loads(body)
    bands = (doc.get("result") or {}).get("bands") or []
    ac = None
    dc = None
    dc_max = None
    for b in bands:
        ct = b.get("currentType")
        en = b.get("energy") or {}
        mn, mx = en.get("min"), en.get("max")
        if ct == 1 and isinstance(mn, (int, float)):
            ac = round(float(mn), 2)
        elif ct == 2 and isinstance(mn, (int, float)):
            dc = round(float(mn), 2)
            dc_max = round(float(mx), 2) if isinstance(mx, (int, float)) else dc
    if ac is None and dc is None:
        return None
    return {"ac": ac, "dc": dc, "dcMax": dc_max or dc, "source": "official_astor"}


def fetch_official_zes():
    """Official ZES pricing page (zes.net/fiyatlar)."""
    html = http_get("https://zes.net/fiyatlar", timeout=15)
    clean = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))
    dc_m = re.search(r"DC\s+şarjda\s+(\d+[.,]\d+)\s*[–-]\s*(\d+[.,]\d+)\s*TL", clean, re.I)
    ac_m = re.search(r"AC\s+şarjda\s+(\d+[.,]\d+)\s*TL", clean, re.I)
    ac = float(ac_m.group(1).replace(",", ".")) if ac_m else None
    dc = float(dc_m.group(1).replace(",", ".")) if dc_m else None
    dc_max = float(dc_m.group(2).replace(",", ".")) if dc_m else dc
    if ac is None and dc is None:
        return None
    return {"ac": ac, "dc": dc, "dcMax": dc_max, "source": "official_zes"}


def fetch_official_ovolt():
    """Official Ovolt homepage tariff block (ovolt.com.tr)."""
    html = http_get("https://ovolt.com.tr/", timeout=15)
    clean = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))
    ac_m = re.search(r"AC\s+Tarife\s+(\d+[.,]\d+)\s*TL", clean, re.I)
    dc_m = re.search(r"DC\s+Tarife\s+(\d+[.,]\d+)\s*TL\s*-\s*(\d+[.,]\d+)\s*TL", clean, re.I)
    ac = float(ac_m.group(1).replace(",", ".")) if ac_m else None
    dc = float(dc_m.group(1).replace(",", ".")) if dc_m else None
    dc_max = float(dc_m.group(2).replace(",", ".")) if dc_m else dc
    if ac is None and dc is None:
        return None
    return {"ac": ac, "dc": dc, "dcMax": dc_max, "source": "official_ovolt"}


def fetch_official_checkpoint():
    """Official CheckPoint pricing page (checkpoint.com.tr/fiyatlandirma)."""
    html = http_get("https://checkpoint.com.tr/fiyatlandirma", timeout=15)
    clean = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))
    dc_m = re.search(r"DC\s+Hızlı\s+Şarj[^0-9]{0,30}(?:120[–-]240\s*kW\s*)?(\d+[.,]\d+)\s*(?:₺|TL)", clean, re.I)
    ac_m = re.search(r"AC\s+Şarj[^0-9]{0,30}(?:11[–-]22\s*kW\s*)?(\d+[.,]\d+)\s*(?:₺|TL)", clean, re.I)
    ac = float(ac_m.group(1).replace(",", ".")) if ac_m else None
    dc = float(dc_m.group(1).replace(",", ".")) if dc_m else None
    if ac is None and dc is None:
        return None
    return {"ac": ac, "dc": dc, "dcMax": dc, "source": "official_checkpoint"}


def fetch_official_tariffs():
    official = {}
    for op, fn in [
        ("Astor", fetch_official_astor),
        ("ZES", fetch_official_zes),
        ("Ovolt", fetch_official_ovolt),
        ("CheckPoint", fetch_official_checkpoint),
    ]:
        try:
            res = fn()
            if res:
                official[op] = res
        except Exception as err:
            print(f"[WARN] Official tariff fetch failed for {op}: {err}", file=sys.stderr)
    return official


# --- PRIORITY 2: AUTOPEDYA DAILY OFFICIAL OPERATOR CRAWL (26 MAJOR BRANDS AT 07:00 TR) ---

def fetch_autopedya():
    """Machine-readable daily official tariff JSON (updated 07:00 TR daily)."""
    raw = http_get("https://autopedya.com.tr/data/sarj-fiyatlari.json", timeout=20)
    doc = json.loads(raw)
    tariffs = {}
    for o in doc.get("operatorler", []):
        if o.get("durum") and o.get("durum") != "taze":
            continue
        op = normalize_operator(o.get("ad") or o.get("id"))
        if op == "Diğer":
            continue
        ac_obj = o.get("ac") or {}
        dc_obj = o.get("dc") or {}
        ac_min = ac_obj.get("min") if isinstance(ac_obj.get("min"), (int, float)) else None
        dc_min = dc_obj.get("min") if isinstance(dc_obj.get("min"), (int, float)) else None
        dc_max = dc_obj.get("max") if isinstance(dc_obj.get("max"), (int, float)) else dc_min
        if ac_min is None and dc_min is None:
            continue
        tariffs[op] = {
            "ac": round(float(ac_min), 2) if ac_min is not None else None,
            "dc": round(float(dc_min), 2) if dc_min is not None else None,
            "dcMax": round(float(dc_max), 2) if dc_max is not None else None,
            "source": "autopedya_official",
        }
    return doc.get("guncelleme"), tariffs


# --- SECONDARY TARIFF SOURCES ---

def fetch_enucuzsarj():
    """Full operator comparison table at enucuzsarj.com/operatorler."""
    raw = http_get("https://enucuzsarj.com/operatorler", timeout=20)
    rows = re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S)
    tariffs = {}
    for r in rows:
        cells = [
            html_lib.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", c)).strip())
            for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", r, re.S)
        ]
        if len(cells) < 3 or cells[0] == "Operatör":
            continue
        # Stop at the occupancy-fee (TL/dk) table
        if "TL/dk" in " ".join(cells) or "Doğrulandı" in cells[0]:
            break
        op = normalize_operator(cells[0])
        if op == "Diğer":
            continue
        ac_min, _ = parse_price_range(cells[1])
        dc_min, dc_max = parse_price_range(cells[2])
        if ac_min is None and dc_min is None:
            continue
        tariffs[op] = {
            "ac": ac_min,
            "dc": dc_min,
            "dcMax": dc_max,
            "source": "enucuzsarj",
        }
    return tariffs


def fetch_sarjfiyatlari():
    raw = http_get("https://sarjfiyatlari.com.tr/guncel-sarj-fiyatlari", timeout=20)
    rows = re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S)
    tariffs = {}
    for r in rows:
        cells = [
            html_lib.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", c)).strip())
            for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", r, re.S)
        ]
        if len(cells) < 4:
            continue
        op_cell = cells[1]
        if not op_cell or op_cell == "Operatör" or "Sponsorlu" in op_cell:
            continue
        clean_name = re.sub(r"\s+\d[\d.]*\s+istasyon.*$", "", op_cell)
        clean_name = re.sub(r"\s+Son güncelleme:.*$", "", clean_name).strip()
        op = normalize_operator(clean_name)
        if op == "Diğer":
            continue
        ac_min, _ = parse_price_range(cells[2])
        dc_min, dc_max = parse_price_range(cells[3])
        if ac_min is None and dc_min is None:
            continue
        tariffs[op] = {
            "ac": ac_min,
            "dc": dc_min,
            "dcMax": dc_max,
            "source": "sarjfiyatlari",
        }
    return tariffs


def fetch_esarjradar_all():
    idx = json.loads(http_get("https://esarjradar.com/api/index.json", timeout=20))
    iller_doc = json.loads(http_get("https://esarjradar.com/api/iller.json", timeout=20))
    iller = iller_doc.get("iller", [])

    def fetch_one(il):
        doc = json.loads(http_get(il["istasyonlar"], timeout=20))
        return il["slug"], il["ad"], doc.get("istasyonlar", [])

    provinces = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(fetch_one, il) for il in iller]
        for f in concurrent.futures.as_completed(futs):
            try:
                slug, city_name, items = f.result()
                provinces[slug] = {"city": city_name, "items": items}
            except Exception as err:
                print(f"[WARN] Province fetch failed: {err}", file=sys.stderr)

    return idx.get("guncellendi"), provinces


def fetch_osm_turkey():
    q = (
        '[out:json][timeout:45];'
        'area["ISO3166-1"="TR"]->.tr;'
        '(node["amenity"="charging_station"](area.tr);'
        'way["amenity"="charging_station"](area.tr););'
        'out center tags;'
    )
    mirrors = [
        "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
        "https://overpass-api.de/api/interpreter",
        "https://overpass.kumi.systems/api/interpreter",
    ]
    for mirror in mirrors:
        try:
            body = http_get(
                mirror,
                data=urllib.parse.urlencode({"data": q}).encode("utf-8"),
                timeout=45,
            )
            doc = json.loads(body)
            return doc.get("elements", []), mirror
        except Exception as err:
            print(f"[WARN] Overpass mirror {mirror} failed: {err}", file=sys.stderr)
    return [], None


def extract_osm_specs(tags):
    sockets = []
    max_kw = 0.0
    total_cnt = 0
    for k, v in tags.items():
        if k.startswith("socket:") and k.count(":") == 1:
            sn = k.split(":")[1]
            if "type2_combo" in sn or "ccs" in sn or "tesla" in sn:
                if "CCS2" not in sockets:
                    sockets.append("CCS2")
            elif "type2" in sn:
                if "Type2" not in sockets:
                    sockets.append("Type2")
            elif "chademo" in sn:
                if "CHAdeMO" not in sockets:
                    sockets.append("CHAdeMO")
            try:
                total_cnt += int(v)
            except Exception:
                pass
        if k.endswith(":output") or k == "charging_station:output":
            m = re.search(r"(\d+(?:[.,]\d+)?)", str(v))
            if m:
                val = float(m.group(1).replace(",", "."))
                if val > max_kw:
                    max_kw = val
    if not total_cnt and tags.get("capacity"):
        m = re.search(r"\d+", str(tags["capacity"]))
        if m:
            total_cnt = int(m.group(0))
    return (sockets or ["CCS2"]), (int(round(max_kw)) if max_kw > 0 else 22), (total_cnt or 1)


def main():
    t0 = time.time()
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    # 1. Fetch EPDK / eŞarjRadar (primary station backbone + EPDK daily prices)
    epdk_updated, provinces_raw = fetch_esarjradar_all()
    if len(provinces_raw) < 60:
        print(f"[ERROR] Too few provinces fetched ({len(provinces_raw)}). Aborting.", file=sys.stderr)
        sys.exit(1)

    # 2. Fetch Priority 1 direct official operator tariffs (Astor, CheckPoint, ZES, Ovolt)
    official_tariffs = fetch_official_tariffs()

    # 3. Fetch Priority 2 autopedya daily official crawl (26 major brands verified at 07:00 TR)
    autopedya_updated = None
    autopedya_tariffs = {}
    try:
        autopedya_updated, autopedya_tariffs = fetch_autopedya()
    except Exception as err:
        print(f"[WARN] autopedya failed: {err}", file=sys.stderr)

    # 4. Collect EPDK long-tail tariffs from provinces_raw
    epdk_tariffs = {}
    for pinfo in provinces_raw.values():
        for s in pinfo["items"]:
            f = s.get("fiyat") or {}
            ac_p = f.get("ac") if isinstance(f.get("ac"), (int, float)) else None
            dc_p = f.get("dc") if isinstance(f.get("dc"), (int, float)) else None
            if ac_p is None and dc_p is None:
                continue
            op = normalize_operator(s.get("operator"), s.get("ad"))
            if op not in epdk_tariffs:
                epdk_tariffs[op] = {"ac": ac_p, "dc": dc_p, "dcMax": dc_p, "source": "epdk_daily"}

    # 5. Fetch Priority 3 (enucuzsarj.com/operatorler) & Priority 4 (sarjfiyatlari.com.tr)
    eu_tariffs = {}
    sf_tariffs = {}
    try:
        eu_tariffs = fetch_enucuzsarj()
    except Exception as err:
        print(f"[WARN] enucuzsarj failed: {err}", file=sys.stderr)

    try:
        sf_tariffs = fetch_sarjfiyatlari()
    except Exception as err:
        print(f"[WARN] sarjfiyatlari failed: {err}", file=sys.stderr)

    prev_tariffs = load_previous_tariffs()

    # Build final unified tariff map in strict freshness priority (later layers override earlier):
    #   previous cache < epdk_daily (long tail) < sarjfiyatlari < enucuzsarj < autopedya (26 official) < official_direct (4 live APIs/pages)
    final_tariffs = {}
    for layer in (prev_tariffs, epdk_tariffs, sf_tariffs, eu_tariffs, autopedya_tariffs, official_tariffs):
        for op, val in layer.items():
            if val and (val.get("ac") is not None or val.get("dc") is not None):
                final_tariffs[op] = {
                    "ac": val.get("ac"),
                    "dc": val.get("dc"),
                    "dcMax": val.get("dcMax") if val.get("dcMax") is not None else val.get("dc"),
                    "source": val.get("source", "unknown"),
                }

    # 5. Build province station records using final_tariffs so stations & tariffs.json match 100%
    all_records = []
    grid = {}
    province_centroids = {}

    def add_grid(idx, lat, lng):
        b = (int(lat / 0.002), int(lng / 0.002))
        grid.setdefault(b, []).append(idx)

    def find_match(lat, lng, op, radius_m=85.0):
        lb, lob = int(lat / 0.002), int(lng / 0.002)
        best_i, best_d = None, 1e9
        for dl in (-1, 0, 1):
            for dlo in (-1, 0, 1):
                for idx in grid.get((lb + dl, lob + dlo), []):
                    rec = all_records[idx]
                    d = haversine_m(lat, lng, rec["lat"], rec["lng"])
                    if d <= radius_m and (rec["operator"] == op or (op == "Diğer" and d <= 35.0)):
                        if d < best_d:
                            best_d = d
                            best_i = idx
        return best_i

    epdk_total = 0
    for slug, pinfo in provinces_raw.items():
        city = pinfo["city"]
        lats, lngs = [], []
        for idx_in_city, s in enumerate(pinfo["items"]):
            lat, lng = s.get("enlem"), s.get("boylam")
            if not isinstance(lat, (int, float)) or not isinstance(lng, (int, float)):
                continue
            if lat == 0 and lng == 0:
                continue
            epdk_total += 1
            lats.append(lat)
            lngs.append(lng)

            op = normalize_operator(s.get("operator"), s.get("ad"))
            connectors = s.get("soketler") or ["CCS2"]
            max_kw = int(round(s["gucKw"])) if isinstance(s.get("gucKw"), (int, float)) and s["gucKw"] > 0 else 22
            has_dc = any("CCS" in c.upper() or "CHADEMO" in c.upper() for c in connectors) or max_kw >= 25
            has_ac = any("TYPE2" in c.upper() or "AC" in c.upper() for c in connectors) or not has_dc

            sources = ["esarjradar_epdk"]
            t = final_tariffs.get(op)
            if t and (t.get("ac") is not None or t.get("dc") is not None):
                ac_p = t.get("ac")
                dc_p = t.get("dc")
                dc_max = t.get("dcMax") if t.get("dcMax") is not None else dc_p
                t_src = t.get("source", "epdk_daily")
                if t_src == "epdk_daily":
                    p_src = "epdk_daily"
                else:
                    p_src = "tariff_enriched"
                    if t_src not in sources:
                        sources.append(t_src)
            else:
                ac_p = None
                dc_p = None
                dc_max = None
                p_src = "none"

            rec = {
                "id": f"epdk-{s['epdkNo']}" if s.get("epdkNo") else f"tr-{slug}-{idx_in_city}",
                "epdkNo": s.get("epdkNo"),
                "name": (s.get("ad") or f"{op} İstasyonu").strip(),
                "operator": op,
                "rawOperator": s.get("operator") or "",
                "slug": slug,
                "city": city,
                "district": (s.get("ilce") or "").strip(),
                "address": (s.get("adres") or "").strip(),
                "lat": round(float(lat), 6),
                "lng": round(float(lng), 6),
                "maxKw": max_kw,
                "hasAc": has_ac,
                "hasDc": has_dc,
                "connectors": connectors,
                "socketCount": s.get("soketSayisi") if isinstance(s.get("soketSayisi"), int) else len(connectors),
                "acPrice": ac_p,
                "dcPrice": dc_p,
                "dcPriceMax": dc_max,
                "priceSource": p_src,
                "greenEnergy": bool(s.get("yesilEnerji")),
                "venueType": s.get("mekanTuru") or "",
                "sources": sources,
            }
            gidx = len(all_records)
            all_records.append(rec)
            add_grid(gidx, rec["lat"], rec["lng"])

        if lats:
            province_centroids[slug] = (city, sum(lats) / len(lats), sum(lngs) / len(lngs))

    # 6. Merge OSM Overpass (optional non-fatal enricher)
    osm_els, osm_mirror = fetch_osm_turkey()
    osm_matched = 0
    osm_added = 0
    for e in osm_els:
        lat = e.get("lat") if "lat" in e else e.get("center", {}).get("lat")
        lng = e.get("lon") if "lon" in e else e.get("center", {}).get("lon")
        if lat is None or lng is None:
            continue
        tags = e.get("tags", {})
        raw_op = tags.get("operator") or tags.get("brand") or tags.get("network") or ""
        name = tags.get("name") or raw_op or "Şarj İstasyonu"
        op = normalize_operator(raw_op, name)
        sockets, max_kw, sock_cnt = extract_osm_specs(tags)

        midx = find_match(float(lat), float(lng), op, radius_m=85.0)
        if midx is not None:
            osm_matched += 1
            rec = all_records[midx]
            if "osm_overpass" not in rec["sources"]:
                rec["sources"].append("osm_overpass")
            for sk in sockets:
                if sk not in rec["connectors"]:
                    rec["connectors"].append(sk)
        else:
            if op == "Diğer" and name == "Şarj İstasyonu":
                continue
            osm_added += 1
            best_slug, best_city, best_d = None, "", 1e9
            for sl, (cname, clat, clng) in province_centroids.items():
                d = (float(lat) - clat) ** 2 + (float(lng) - clng) ** 2
                if d < best_d:
                    best_d = d
                    best_slug = sl
                    best_city = cname
            if not best_slug:
                continue

            has_dc = any("CCS" in c.upper() or "CHADEMO" in c.upper() for c in sockets) or max_kw >= 25
            has_ac = any("TYPE2" in c.upper() or "AC" in c.upper() for c in sockets) or not has_dc
            t = final_tariffs.get(op)
            ac_p = t.get("ac") if t else None
            dc_p = t.get("dc") if t else None
            dc_max = (t.get("dcMax") or dc_p) if t else None
            p_src = "tariff_enriched" if (ac_p is not None or dc_p is not None) else "none"

            addr = " ".join(
                filter(None, [tags.get("addr:street"), tags.get("addr:housenumber"), tags.get("addr:district")])
            ).strip()
            rec = {
                "id": f"osm-{e.get('type')}-{e.get('id')}",
                "epdkNo": None,
                "name": name.strip(),
                "operator": op,
                "rawOperator": raw_op,
                "slug": best_slug,
                "city": best_city,
                "district": (tags.get("addr:district") or tags.get("addr:suburb") or "").strip(),
                "address": addr,
                "lat": round(float(lat), 6),
                "lng": round(float(lng), 6),
                "maxKw": max_kw,
                "hasAc": has_ac,
                "hasDc": has_dc,
                "connectors": sockets,
                "socketCount": sock_cnt,
                "acPrice": ac_p,
                "dcPrice": dc_p,
                "dcPriceMax": dc_max,
                "priceSource": p_src,
                "greenEnergy": False,
                "venueType": "",
                "sources": ["osm_overpass"],
            }
            gidx = len(all_records)
            all_records.append(rec)
            add_grid(gidx, rec["lat"], rec["lng"])

    # 7. Group by province and write compact CDN JSON files
    os.makedirs(IL_DIR, exist_ok=True)
    by_slug = {}
    for rec in all_records:
        sl = rec.pop("slug")
        by_slug.setdefault(sl, []).append(rec)

    priced_total = sum(1 for r in all_records if r["acPrice"] is not None or r["dcPrice"] is not None)
    province_index = []

    for sl in sorted(by_slug.keys()):
        items = by_slug[sl]
        city_name = province_centroids.get(sl, (sl, 0, 0))[0]
        out_doc = {
            "slug": sl,
            "city": city_name,
            "epdkUpdatedAt": epdk_updated,
            "generatedAtUtc": now_utc,
            "count": len(items),
            "stations": items,
        }
        with open(os.path.join(IL_DIR, f"{sl}.json"), "w", encoding="utf-8") as fp:
            json.dump(out_doc, fp, ensure_ascii=False, separators=(",", ":"))
        province_index.append({"slug": sl, "city": city_name, "count": len(items)})

    tariffs_doc = {
        "generatedAtUtc": now_utc,
        "count": len(final_tariffs),
        "tariffs": dict(sorted(final_tariffs.items(), key=lambda kv: kv[0])),
    }
    with open(os.path.join(API_DIR, "tariffs.json"), "w", encoding="utf-8") as fp:
        json.dump(tariffs_doc, fp, ensure_ascii=False, indent=2)

    index_doc = {
        "name": "Volen Turkey EV Charging Dataset",
        "generatedAtUtc": now_utc,
        "epdkUpdatedAt": epdk_updated,
        "elapsedSeconds": round(time.time() - t0, 2),
        "totals": {
            "provinces": len(by_slug),
            "stations": len(all_records),
            "pricedStations": priced_total,
            "pricedPercent": round(priced_total * 100 / max(1, len(all_records)), 2),
        },
        "sources": {
            "official_direct": {"brands": sorted(official_tariffs.keys()), "count": len(official_tariffs)},
            "autopedya_official": {"tariffs": len(autopedya_tariffs), "updated": autopedya_updated},
            "esarjradar_epdk": {"stations": epdk_total, "tariffs": len(epdk_tariffs), "updated": epdk_updated},
            "osm_overpass": {"fetched": len(osm_els), "matched": osm_matched, "added": osm_added, "mirror": osm_mirror},
            "enucuzsarj": {"tariffs": len(eu_tariffs)},
            "sarjfiyatlari": {"tariffs": len(sf_tariffs)},
        },
        "provinces": province_index,
    }
    with open(os.path.join(API_DIR, "index.json"), "w", encoding="utf-8") as fp:
        json.dump(index_doc, fp, ensure_ascii=False, indent=2)

    print(json.dumps({
        "generatedAtUtc": now_utc,
        "totals": index_doc["totals"],
        "sources": index_doc["sources"],
        "official_tariffs": official_tariffs,
        "elapsedSeconds": index_doc["elapsedSeconds"],
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
