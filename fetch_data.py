import os
import json
import asyncio
import datetime
import requests
import websockets
from supabase import create_client

AISHUB_USER = os.environ.get("AISHUB_USERNAME", "").strip()
FRED_KEY = os.environ.get("FRED_API_KEY", "").strip()
AIS_KEY = os.environ.get("AISSTREAM_API_KEY", "").strip()
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip()

SLASH = chr(47)
DBL = SLASH * 2

if SUPABASE_URL and not SUPABASE_URL.startswith("http"):
    SUPABASE_URL = f"https:{DBL}{SUPABASE_URL}"

PORTS = {
    "PORT_NOLA": {"name": "Port of New Orleans", "region": "Gulf Coast", "lat": 29.93, "lon": -90.06},
    "PORT_BTR": {"name": "Port of Greater Baton Rouge", "region": "Lower Mississippi", "lat": 30.43, "lon": -91.20},
    "PORT_SOUTH_LA": {"name": "Port of South Louisiana (Grain & Petrochemical Corridor)", "region": "Lower Mississippi", "lat": 30.05, "lon": -90.58},
    "PORT_MIA": {"name": "Port of Miami", "region": "Southeast", "lat": 25.77, "lon": -80.17}
}

AIRPORTS = {
    "MSY": {"name": "Louis Armstrong New Orleans Intl", "region": "Gulf Coast", "icao": "KMSY", "lat": 29.99, "lon": -90.25},
    "BTR": {"name": "Baton Rouge Metropolitan Airport", "region": "Lower Mississippi", "icao": "KBTR", "lat": 30.53, "lon": -91.15},
    "SDF": {"name": "Louisville Muhammad Ali Intl (UPS Worldport)", "region": "Ohio Valley", "icao": "KSDF", "lat": 38.17, "lon": -85.73}
}

COMMODITY_SERIES = {
    "us_retail_diesel_usd_gal": ("GASDESW", "U.S. No. 2 Retail Diesel ($/gal)"),
    "gulf_coast_ulsd_usd_gal": ("DDFUELUSGULF", "Gulf Coast Ultra-Low-Sulfur Diesel ($/gal)"),
    "henry_hub_natgas_usd_mmbtu": ("DHHNGSP", "Henry Hub Natural Gas ($/MMBtu)"),
    "wti_crude_oil_usd_bbl": ("DCOILWTICO", "WTI Crude Oil ($/bbl)"),
    "mont_belvieu_propane_usd_gal": ("DPROPANEMBTX", "Mont Belvieu TX/LA Propane ($/gal)"),
    "padd3_refinery_utilization_pct": ("WPULEUS3", "Gulf Coast (PADD 3) Refinery Utilization (%)"),
    "deep_sea_freight_ppi": ("PCU483111483111", "U.S. Deep-Sea Freight Transportation PPI"),
    "us_grains_ppi": ("WPU012", "U.S. Grains Producer Price Index"),
    "rail_carloads": ("RAILFRTCARLOADSD11", "U.S. Rail Freight Carloads (SA)"),
    "rail_intermodal": ("RAILFRTINTERMODALD11", "U.S. Rail Freight Intermodal (Units)"),
}

def get_fred_latest(series_id):
    if not FRED_KEY:
        return None
    url = f"https:{DBL}api.stlouisfed.org{SLASH}fred{SLASH}series{SLASH}observations"
    params = {"series_id": series_id, "api_key": FRED_KEY, "file_type": "json", "sort_order": "desc", "limit": 5}
    try:
        r = requests.get(url, params=params, headers={"Accept": "application/json"}, timeout=15).json()
        for obs in r.get("observations", []):
            if obs.get("value") not in (None, "."):
                return float(obs["value"])
    except Exception as e:
        print(f"FRED error ({series_id}): {e}")
    return None

def get_noaa_river_gauge(lid):
    url = f"https:{DBL}api.water.noaa.gov{SLASH}nwps{SLASH}v1{SLASH}gauges{SLASH}{lid}"
    try:
        r = requests.get(url, headers={"Accept": "application/json"}, timeout=12).json()
        obs = r.get("status", {}).get("observed", {})
        primary = obs.get("primary")
        stage_ft = round(float(primary), 2) if primary is not None else None
        if stage_ft is None:
            draft_status, max_safe_draft_ft = "Gauge Unavailable", None
        elif stage_ft < 3.5:
            draft_status, max_safe_draft_ft = "Low-Water Draft Restriction Risk", round(43.5 + stage_ft, 1)
        elif stage_ft >= 15.0:
            draft_status, max_safe_draft_ft = "High-Water Current / Tow Restriction", 47.0
        else:
            draft_status, max_safe_draft_ft = "Optimal Deep-Draft Channel", 47.0
        return {
            "gauge_id": lid,
            "name": r.get("name", lid),
            "stage_ft": stage_ft,
            "flood_category": obs.get("floodCategory", "normal"),
            "draft_status": draft_status,
            "max_safe_draft_ft": max_safe_draft_ft,
            "observed_at": obs.get("validTime")
        }
    except Exception as e:
        print(f"NOAA river gauge error ({lid}): {e}")
        return {"gauge_id": lid, "stage_ft": None, "draft_status": "Gauge Unavailable"}

def get_noaa_sw_pass_tide():
    url = f"https:{DBL}api.tidesandcurrents.noaa.gov{SLASH}api{SLASH}prod{SLASH}datagetter"
    params = {"station": "8760922", "product": "water_level", "datum": "MLLW", "time_zone": "gmt", "units": "english", "format": "json", "date": "latest"}
    try:
        r = requests.get(url, params=params, timeout=10).json()
        data = r.get("data", [])
        if data:
            latest = data[-1]
            return {"station_id": "8760922", "name": "Pilots Station East, SW Pass", "water_level_ft_mllw": round(float(latest["v"]), 2), "observed_at_gmt": latest.get("t")}
    except Exception as e:
        print(f"NOAA SW Pass tide error: {e}")
    return {"station_id": "8760922", "water_level_ft_mllw": None}

def get_usgs_river_discharge():
    url = f"https:{DBL}waterservices.usgs.gov{SLASH}nwis{SLASH}iv{SLASH}"
    params = {"format": "json", "sites": "07374000,07374525", "parameterCd": "00060,00065", "siteStatus": "all"}
    discharge = {}
    try:
        r = requests.get(url, params=params, timeout=12).json()
        for ts in r.get("value", {}).get("timeSeries", []):
            site_code = ts.get("sourceInfo", {}).get("siteCode", [{}])[0].get("value")
            pcode = ts.get("variable", {}).get("variableCode", [{}])[0].get("value")
            vals = ts.get("values", [{}])[0].get("value", [])
            if site_code and vals:
                latest_val = vals[-1].get("value")
                if latest_val not in (None, "-999999"):
                    entry = discharge.setdefault(site_code, {
                        "site_id": site_code,
                        "name": ts.get("sourceInfo", {}).get("siteName", site_code),
                        "discharge_cfs": None,
                        "gage_height_ft": None,
                        "tow_impact": "Normal Barge Tow Flow",
                        "observed_at": vals[-1].get("dateTime")
                    })
                    if pcode == "00060":
                        cfs = int(float(latest_val))
                        entry["discharge_cfs"] = cfs
                        entry["tow_impact"] = "High-Current Tow Restriction (>1M cfs)" if cfs >= 1000000 else "Normal Barge Tow Flow"
                    elif pcode == "00065":
                        entry["gage_height_ft"] = round(float(latest_val), 2)
    except Exception as e:
        print(f"USGS river discharge error: {e}")
    return discharge

def get_noaa_weather(lat, lon):
    headers = {"User-Agent": "ArcturusTerminalTelemetry/1.0 (founder@arcturusterminal.com)", "Accept": "application/geo+json"}
    try:
        pt = requests.get(f"https:{DBL}api.weather.gov{SLASH}points{SLASH}{lat},{lon}", headers=headers, timeout=10).json()
        fc = requests.get(pt["properties"]["forecastHourly"], headers=headers, timeout=10).json()
        periods = fc["properties"]["periods"]
        if periods:
            cur = periods
            return f"{cur['temperature']}°F, {cur['shortForecast']}, Wind {cur['windSpeed']}"
    except Exception:
        pass
    return "Telemetry Nominal"

def get_nws_marine_river_alerts():
    url = f"https:{DBL}api.weather.gov{SLASH}alerts{SLASH}active?area=LA"
    headers = {"User-Agent": "ArcturusTerminalTelemetry/1.0 (founder@arcturusterminal.com)", "Accept": "application/geo+json"}
    keywords = ("Flood", "Marine", "Fog", "Gale", "Small Craft", "River", "Storm", "Hurricane", "Wind")
    alerts = []
    try:
        r = requests.get(url, headers=headers, timeout=10).json()
        for feat in r.get("features", []):
            props = feat.get("properties", {})
            event = props.get("event", "")
            if any(k.lower() in event.lower() for k in keywords):
                alerts.append({"event": event, "severity": props.get("severity", "Unknown"), "area": (props.get("areaDesc") or "")[:120], "headline": (props.get("headline") or event)[:160]})
    except Exception as e:
        print(f"NWS alerts error: {e}")
    return alerts[:8]

def get_faa_delays():
    delays = {}
    try:
        text = requests.get(f"https:{DBL}nasstatus.faa.gov{SLASH}api{SLASH}airport-status-information", timeout=10).text
        for code in ["MSY", "BTR", "SDF"]:
            delays[code] = "Delay Advisory" if f">{code}<" in text else "Normal Operations"
    except Exception:
        for code in ["MSY", "BTR", "SDF"]:
            delays[code] = "Normal Operations"
    return delays

def get_aishub_ships():
    """Commercial-safe AISHub JSON query for Lower Mississippi Corridor + Miami."""
    vessels_by_port = {"PORT_NOLA": [], "PORT_SOUTH_LA": [], "PORT_BTR": [], "PORT_MIA": []}
    url = (
        f"https:{DBL}data.aishub.net{SLASH}ws.php?username={AISHUB_USER}"
        "&format=1&output=json&compress=0&latmin=25.0&latmax=30.7&lonmin=-93.5&lonmax=-79.7"
    )
    allowed_types = set(range(60, 90)) | {31, 32, 52}
    try:
        r = requests.get(url, timeout=15).json()
        records = r[1] if isinstance(r, list) and len(r) > 1 else []
        for item in records:
            stype = item.get("TYPE")
            if stype in {30, 36, 37}:
                continue
            if stype is not None and stype not in allowed_types:
                continue
            lat = float(item.get("LATITUDE", 0))
            lon = float(item.get("LONGITUDE", 0))
            if not lat or not lon:
                continue
            v = {
                "mmsi": str(item.get("MMSI", "")),
                "name": (item.get("NAME") or f"VESSEL-{item.get('MMSI')}").strip(),
                "lat": round(lat, 5),
                "lon": round(lon, 5),
                "sog": round(float(item.get("SOG", 0)), 1),
                "cog": round(float(item.get("COG", 0)), 1),
                "category": (
                    "Cruise/Passenger" if (stype and 60 <= stype <= 69)
                    else "Tanker" if (stype and 80 <= stype <= 89)
                    else "Tug/Tow" if stype in {31, 32, 52}
                    else "Commercial Vessel"
                )
            }
            if v["lat"] < 27.0:
                vessels_by_port["PORT_MIA"].append(v)
            elif v["lat"] >= 30.30:
                vessels_by_port["PORT_BTR"].append(v)
            elif v["lon"] <= -90.35:
                vessels_by_port["PORT_SOUTH_LA"].append(v)
            else:
                vessels_by_port["PORT_NOLA"].append(v)
    except Exception as e:
        print(f"AISHub fetch error: {e}")
    return vessels_by_port

async def get_live_ships():
    """90-second AIS sweep filtered to commercial ships, tankers, cruise liners & tugs."""
    vessels_by_port = {"PORT_NOLA": [], "PORT_SOUTH_LA": [], "PORT_BTR": [], "PORT_MIA": []}
    if not AIS_KEY:
        print("No AIS_KEY found.")
        return vessels_by_port
    sub_msg = {
        "APIKey": AIS_KEY,
        "BoundingBoxes": [
            [[27.00, -93.50], [30.70, -87.50]],
            [[25.00, -80.50], [26.20, -79.70]]
        ],
        "FilterMessageTypes": ["PositionReport", "ShipStaticData"]
    }
    allowed_types = set(range(60, 90)) | {31, 32, 52}
    static_info = {}
    positions = {}

    try:
        async with websockets.connect(f"wss:{DBL}stream.aisstream.io{SLASH}v0{SLASH}stream", open_timeout=20) as ws:
            await ws.send(json.dumps(sub_msg))
            end_time = asyncio.get_event_loop().time() + 90
            while asyncio.get_event_loop().time() < end_time:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=5)
                    msg = json.loads(raw)
                    meta = msg.get("MetaData", {})
                    mtype = msg.get("MessageType", "")
                    body = msg.get("Message", {}).get(mtype, {})
                    mmsi = str(meta.get("MMSI", ""))
                    if not mmsi:
                        continue

                    if mtype == "ShipStaticData":
                        dim = body.get("Dimension", {})
                        length_m = (dim.get("A", 0) or 0) + (dim.get("B", 0) or 0)
                        static_info[mmsi] = {
                            "ship_type": body.get("Type"),
                            "length_m": length_m,
                            "name": (body.get("Name") or meta.get("ShipName") or f"VESSEL-{mmsi}").strip()
                        }

                    lat = meta.get("latitude") or body.get("Latitude")
                    lon = meta.get("longitude") or body.get("Longitude")
                    if lat is not None and lon is not None:
                        positions[mmsi] = {
                            "mmsi": mmsi,
                            "name": (meta.get("ShipName") or f"VESSEL-{mmsi}").strip(),
                            "lat": round(float(lat), 5),
                            "lon": round(float(lon), 5),
                            "sog": round(float(body.get("Sog", 0)), 1),
                            "cog": round(float(body.get("Cog", 0)), 1)
                        }
                except asyncio.TimeoutError:
                    continue
    except Exception as e:
        print(f"AIS sweep error: {e}")

    print(f"AIS raw ships captured: {len(positions)}")
    for mmsi, v in positions.items():
        st = static_info.get(mmsi, {})
        stype = st.get("ship_type")
        length_m = st.get("length_m", 0)
        if stype in {30, 36, 37}:
            continue
        if stype is not None and stype not in allowed_types and length_m < 30:
            continue
        if st.get("name"):
            v["name"] = st["name"]
        v["category"] = (
            "Cruise/Passenger" if (stype and 60 <= stype <= 69)
            else "Tanker" if (stype and 80 <= stype <= 89)
            else "Tug/Tow" if stype in {31, 32, 52}
            else "Commercial Vessel"
        )

        if v["lat"] < 27.0:
            vessels_by_port["PORT_MIA"].append(v)
        elif v["lat"] >= 30.30:
            vessels_by_port["PORT_BTR"].append(v)
        elif v["lon"] <= -90.35:
            vessels_by_port["PORT_SOUTH_LA"].append(v)
        else:
            vessels_by_port["PORT_NOLA"].append(v)

    return vessels_by_port
    
def compute_corridor_congestion_index(carrollton_stage, btr_cfs, marine_alerts, faa_status, ship_count):
    river_pts = 15.0 if carrollton_stage is None else (40.0 if carrollton_stage < 3.5 else (25.0 if carrollton_stage < 5.0 else (30.0 if carrollton_stage >= 15.0 else 10.0)))
    flow_pts = 8.0 if btr_cfs is None else (20.0 if btr_cfs >= 1000000 else (12.0 if btr_cfs >= 700000 else 5.0))
    ship_pts = min(20.0, ship_count * 0.4)
    alert_pts = min(15.0, len(marine_alerts) * 5.0)
    air_pts = (3.0 if "Delay" in faa_status.get("MSY", "") else 0.0) + (2.0 if "Delay" in faa_status.get("BTR", "") else 0.0)
    return round(min(100.0, river_pts + flow_pts + ship_pts + alert_pts + air_pts), 1)

def get_noaa_river_forecast():
    """Official NOAA NWPS 5-day predicted river stage & safe draft trajectory for NORL1 & BTRL1."""
    forecasts = {}
    gauges = {
        "NORL1": {"name": "Carrollton (New Orleans)", "offset_ft": 43.5},
        "BTRL1": {"name": "Baton Rouge", "offset_ft": 35.0},
    }
    for lid, meta in gauges.items():
        url = f"https:{DBL}api.water.noaa.gov{SLASH}nwps{SLASH}v1{SLASH}gauges{SLASH}{lid}{SLASH}stageflow"
        try:
            r = requests.get(url, timeout=12).json()
            fc_points = r.get("forecast", {}).get("data", [])
            daily_samples = []
            seen_dates = set()
            for pt in fc_points:
                ts = pt.get("validTime", "")
                val = pt.get("primary")
                if ts and val is not None and val > -900:
                    day_key = ts[:10]
                    if day_key not in seen_dates and len(daily_samples) < 5:
                        seen_dates.add(day_key)
                        stage = round(float(val), 2)
                        safe_draft = round(min(50.0, meta["offset_ft"] + stage), 1)
                        daily_samples.append({
                            "date": day_key,
                            "predicted_stage_ft": stage,
                            "predicted_safe_draft_ft": safe_draft,
                        })
            forecasts[lid] = {"name": meta["name"], "five_day": daily_samples}
        except Exception as e:
            print(f"NOAA forecast error ({lid}): {e}")
    return forecasts


def get_usace_lock_status():
    """U.S. Army Corps of Engineers (USACE) real-time lock status for Lower Mississippi / GIWW locks."""
    locks = []
    # USACE RiverGages / Lock Performance Management public JSON endpoint (New Orleans District MVN)
    url = f"https:{DBL}ndc.ops.usace.army.mil{SLASH}ords{SLASH}lpms{SLASH}lock_status_report?river_code=MI"
    target_keywords = ("ALGIERS", "HARVEY", "INNER HARBOR", "PORT ALLEN", "BAYOU SORREL", "OLD RIVER")
    try:
        r = requests.get(url, timeout=12).json()
        items = r.get("items", []) if isinstance(r, dict) else []
        for item in items:
            name = str(item.get("lock_name", "")).upper()
            if any(k in name for k in target_keywords):
                locks.append({
                    "lock_name": item.get("lock_name"),
                    "status": item.get("lock_status", "OPEN"),
                    "avg_delay_hrs": item.get("avg_delay_hrs", 0),
                    "vessels_waiting": item.get("vessels_waiting", 0),
                })
    except Exception as e:
        print(f"USACE lock status warning: {e}")
    return locks

def get_usda_mississippi_vessels():
    """Official USDA FGIS individual ocean grain vessel loadings on the Mississippi River (Public Domain)."""
    url = (
        f"https:{DBL}agtransport.usda.gov{SLASH}resource{SLASH}sruw-w49i.json"
        "?$where=port='MISSISSIPPI R.' AND type_carrier_text='SHIP'"
        "&$order=cert_date DESC&$limit=25"
    )
    shipments = []
    try:
        r = requests.get(url, timeout=15).json()
        if isinstance(r, list):
            for row in r:
                shipments.append({
                    "vessel_name": (row.get("carrier_name") or "OCEAN VESSEL").strip(),
                    "grain": (row.get("grain") or "").strip(),
                    "grade": (row.get("grade") or "").strip(),
                    "metric_tons": round(float(row.get("metric_ton") or 0), 1),
                    "destination": (row.get("destination") or "").strip(),
                    "cert_date": (row.get("cert_date") or row.get("date") or "")[:10],
                    "port_region": "MISSISSIPPI R."
                })
    except Exception as e:
        print(f"USDA FGIS vessel fetch warning: {e}")
    return shipments

def get_nola_freight_rail_alerts():
    """Live Louisiana DOTD / 511 Southern Louisiana movable bridge & rail-corridor drayage alerts (Public Domain)."""
    url = f"https:{DBL}www.511la.org{SLASH}api{SLASH}v2{SLASH}get{SLASH}event"
    alerts = []
    keywords = ("RAIL", "TRAIN", "BRIDGE", "TCHOUPITOULAS", "PORT", "IHNC", "CANAL", "PETERS", "AIRLINE", "HUEY")
    try:
        r = requests.get(url, timeout=12).json()
        items = r if isinstance(r, list) else r.get("events", [])
        for ev in items:
            desc = str(ev.get("Description") or ev.get("Headline") or "")
            road = str(ev.get("RoadwayName") or "")
            combined = f"{road} {desc}".upper()
            lat = ev.get("Latitude")
            lon = ev.get("Longitude")
            in_corridor = (lat is not None and lon is not None and 29.7 <= float(lat) <= 30.6 and -91.4 <= float(lon) <= -89.7)
            if in_corridor and any(k in combined for k in keywords):
                alerts.append({
                    "roadway": road or "Lower Miss Corridor",
                    "headline": desc[:160],
                    "event_type": ev.get("EventType") or "Corridor Alert",
                    "lat": round(float(lat), 5),
                    "lon": round(float(lon), 5),
                })
    except Exception as e:
        print(f"511LA freight corridor alert warning: {e}")
    return alerts[:15]

def get_port_highway_traffic():
    """Live Louisiana DOTD / 511LA highway congestion, crashes & lane closures around ports & MSY/BTR."""
    url = f"https:{DBL}www.511la.org{SLASH}api{SLASH}v2{SLASH}get{SLASH}event"
    traffic_events = []
    corridor_roads = ("I-10", "I-310", "I-510", "I-12", "US-90", "US-61", "LA-1", "LA-3127", "TCHOUPITOULAS", "AIRLINE", "CLEARVIEW", "BRIDGE", "CAUSEWAY")
    try:
        r = requests.get(url, timeout=12).json()
        items = r if isinstance(r, list) else r.get("events", [])
        for ev in items:
            road = str(ev.get("RoadwayName") or "").upper()
            desc = str(ev.get("Description") or ev.get("Headline") or "")
            lat = ev.get("Latitude")
            lon = ev.get("Longitude")
            in_corridor = (lat is not None and lon is not None and 29.7 <= float(lat) <= 30.6 and -91.4 <= float(lon) <= -89.7)
            if in_corridor and (any(r_key in road for r_key in corridor_roads) or "LANE" in desc.upper() or "ACCIDENT" in desc.upper() or "CONGESTION" in desc.upper()):
                traffic_events.append({
                    "roadway": ev.get("RoadwayName") or "Port Corridor",
                    "severity": ev.get("Severity") or "Moderate",
                    "event_type": ev.get("EventType") or "Traffic Incident",
                    "headline": desc[:160],
                    "lat": round(float(lat), 5),
                    "lon": round(float(lon), 5),
                })
    except Exception as e:
        print(f"511LA port highway traffic warning: {e}")
    return traffic_events[:25]

async def main():
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    commodities = {k: {"series_id": sid, "label": lbl, "value": get_fred_latest(sid)} for k, (sid, lbl) in COMMODITY_SERIES.items()}
    diesel = commodities["us_retail_diesel_usd_gal"]["value"]

    river_gauges = {"NORL1": get_noaa_river_gauge("NORL1"), "BTRL1": get_noaa_river_gauge("BTRL1")}
    sw_pass_tide = get_noaa_sw_pass_tide()
    usgs_discharge = get_usgs_river_discharge()
    marine_alerts = get_nws_marine_river_alerts()
    faa_status = get_faa_delays()
    ships_by_port = await get_live_ships()

    corridor_ships = len(ships_by_port["PORT_NOLA"]) + len(ships_by_port["PORT_SOUTH_LA"]) + len(ships_by_port["PORT_BTR"])
    btr_cfs = usgs_discharge.get("07374000", {}).get("discharge_cfs")
    congestion_index = compute_corridor_congestion_index(river_gauges["NORL1"].get("stage_ft"), btr_cfs, marine_alerts, faa_status, corridor_ships)

    rows = []
    for code, cfg in PORTS.items():
        gauge_key = "BTRL1" if code == "PORT_BTR" else "NORL1"
        stage_val = river_gauges[gauge_key].get("stage_ft")
        draft_stat = river_gauges[gauge_key].get("draft_status", "Channel Nominal")
        port_vessels = ships_by_port.get(code, [])
        rows.append({
            "recorded_at": now_iso, "hub_code": code, "hub_name": cfg["name"], "hub_type": "seaport", "region": cfg["region"],
            "status": draft_stat, "primary_metric": len(port_vessels), "secondary_metric": int(round((stage_val or 0) * 10)),
            "weather_summary": get_noaa_weather(cfg["lat"], cfg["lon"]), "diesel_price_usd": diesel, "freight_index": congestion_index,
            "raw_payload": {"vessels": port_vessels, "river_gauge": river_gauges[gauge_key], "sw_pass_tide": sw_pass_tide, "active_marine_alerts": len(marine_alerts)}
        })

    for code, cfg in AIRPORTS.items():
        status = faa_status.get(code, "Normal Operations")
        rows.append({
            "recorded_at": now_iso, "hub_code": code, "hub_name": cfg["name"], "hub_type": "airport", "region": cfg["region"],
            "status": status, "primary_metric": 0 if "Normal" in status else 1, "secondary_metric": 1 if "Delay" in status else 0,
            "weather_summary": get_noaa_weather(cfg["lat"], cfg["lon"]), "diesel_price_usd": diesel, "freight_index": congestion_index,
            "raw_payload": {"faa_status": status, "icao": cfg["icao"]}
        })

    rows.append({
        "recorded_at": now_iso, "hub_code": "LA_CORRIDOR_ECON", "hub_name": "Lower Mississippi River & Louisiana Corridor Intelligence",
        "hub_type": "corridor_index", "region": "Lower Mississippi", "status": river_gauges["NORL1"].get("draft_status", "Telemetry Nominal"),
        "primary_metric": int(round(congestion_index)), "secondary_metric": corridor_ships,
        "weather_summary": f"Carrollton Stage: {river_gauges['NORL1'].get('stage_ft')} ft | Baton Rouge Stage: {river_gauges['BTRL1'].get('stage_ft')} ft",
        "diesel_price_usd": diesel, "freight_index": congestion_index,
        "raw_payload": {"arcturus_congestion_index": congestion_index, "river_gauges": river_gauges, "sw_pass_tide": sw_pass_tide, "usgs_river_discharge": usgs_discharge, "marine_river_alerts": marine_alerts, "commodities": commodities, "usda_grain_vessels": get_usda_mississippi_vessels(), "river_forecast_5d": get_noaa_river_forecast(), "usace_locks": get_usace_lock_status(), "freight_rail_bridge_alerts": get_nola_freight_rail_alerts()},
        "port_highway_traffic": get_port_highway_traffic()
    })

    if SUPABASE_URL and SUPABASE_KEY:
        sb = create_client(SUPABASE_URL, SUPABASE_KEY)
        sb.table("hub_snapshots").insert(rows).execute()
        print("Inserted live ship, hydrology & corridor rows into Supabase.")

    live_output = {"updated_at": now_iso, "macro": {"diesel_price_usd": diesel, "arcturus_congestion_index": congestion_index}, "river_gauges": river_gauges, "sw_pass_tide": sw_pass_tide, "usgs_river_discharge": usgs_discharge, "marine_river_alerts": marine_alerts, "commodities": commodities, "hubs": rows}
    with open("live.json", "w") as f:
        json.dump(live_output, f, indent=2)
    print("Updated live.json successfully.")

if __name__ == "__main__":
    asyncio.run(main())

hc_url = os.environ.get("HEALTHCHECK_URL", "").strip()
if hc_url:
    try:
        requests.get(hc_url, timeout=8)
    except Exception as e:
        print(f"Healthcheck ping warning: {e}")
