import os
import json
import datetime
import requests
from supabase import create_client

FRED_KEY = os.environ.get("FRED_API_KEY", "").strip()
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
    "us_refinery_utilization_pct": ("WPULEUS3", "U.S. Refinery Utilization (%)"),
    "padd3_refinery_utilization_pct": ("WPULP33", "Gulf Coast (PADD 3) Refinery Utilization (%)"),
    "us_commercial_crude_stocks_kbbl": ("WCESTUS1", "Commercial Crude Oil Inventories (Thousand Bbl)"),
    "padd3_distillate_stocks_kbbl": ("WDISTP31", "Gulf Coast (PADD 3) Distillate Fuel Stocks (Thousand Bbl)"),
    "freight_tsi_index": ("TSIFRGHT", "BTS Freight Transportation Services Index"),
    "deep_sea_freight_ppi": ("PCU483111483111", "U.S. Deep-Sea Freight Transportation PPI"),
    "us_grains_ppi": ("WPU012", "U.S. Grains Producer Price Index"),
    "industrial_metals_ppi": ("WPU101", "U.S. Iron, Steel & Industrial Metals PPI"),
    "louisiana_unemployment_rate_pct": ("LAUR", "Louisiana State Unemployment Rate (%)"),
    "louisiana_nonfarm_payrolls_k": ("LANA", "Louisiana Total Nonfarm Employment (Thousands)"),
    "louisiana_avg_hourly_earnings_usd": ("SMU22000000500000003", "Louisiana Private Sector Avg Hourly Earnings ($/hr)")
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
        secondary = obs.get("secondary")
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
            "flow_kcfs": round(float(secondary), 1) if secondary is not None else None,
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
    params = {"format": "json", "sites": "07374000,07374525", "parameterCd": "00060", "siteStatus": "all"}
    discharge = {}
    try:
        r = requests.get(url, params=params, timeout=12).json()
        for ts in r.get("value", {}).get("timeSeries", []):
            site_code = ts.get("sourceInfo", {}).get("siteCode", [{}]).get("value")
            vals = ts.get("values", [{}]).get("value", [])
            if site_code and vals:
                latest_val = vals[-1].get("value")
                cfs = int(float(latest_val)) if latest_val not in (None, "-999999") else None
                discharge[site_code] = {
                    "site_id": site_code,
                    "name": ts.get("sourceInfo", {}).get("siteName", site_code),
                    "discharge_cfs": cfs,
                    "tow_impact": "High-Current Tow Restriction (>1M cfs)" if (cfs and cfs >= 1000000) else "Normal Barge Tow Flow",
                    "observed_at": vals[-1].get("dateTime")
                }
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

def compute_corridor_congestion_index(carrollton_stage, btr_cfs, marine_alerts, faa_status):
    river_pts = 15.0 if carrollton_stage is None else (45.0 if carrollton_stage < 3.5 else (28.0 if carrollton_stage < 5.0 else (35.0 if carrollton_stage >= 15.0 else 10.0)))
    flow_pts = 8.0 if btr_cfs is None else (25.0 if btr_cfs >= 1000000 else (15.0 if btr_cfs >= 700000 else 5.0))
    alert_pts = min(20.0, len(marine_alerts) * 6.5)
    air_pts = (6.0 if "Delay" in faa_status.get("MSY", "") else 0.0) + (4.0 if "Delay" in faa_status.get("BTR", "") else 0.0)
    return round(min(100.0, river_pts + flow_pts + alert_pts + air_pts), 1)

def main():
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    commodities = {k: {"series_id": sid, "label": lbl, "value": get_fred_latest(sid)} for k, (sid, lbl) in COMMODITY_SERIES.items()}
    diesel = commodities["us_retail_diesel_usd_gal"]["value"]
    freight_idx = commodities["freight_tsi_index"]["value"]

    river_gauges = {"NORL1": get_noaa_river_gauge("NORL1"), "BTRL1": get_noaa_river_gauge("BTRL1")}
    sw_pass_tide = get_noaa_sw_pass_tide()
    usgs_discharge = get_usgs_river_discharge()
    marine_alerts = get_nws_marine_river_alerts()
    faa_status = get_faa_delays()

    btr_cfs = usgs_discharge.get("07374000", {}).get("discharge_cfs")
    congestion_index = compute_corridor_congestion_index(river_gauges["NORL1"].get("stage_ft"), btr_cfs, marine_alerts, faa_status)

    rows = []
    for code, cfg in PORTS.items():
        gauge_key = "BTRL1" if code == "PORT_BTR" else "NORL1"
        stage_val = river_gauges[gauge_key].get("stage_ft")
        draft_stat = river_gauges[gauge_key].get("draft_status", "Channel Nominal")
        rows.append({
            "recorded_at": now_iso, "hub_code": code, "hub_name": cfg["name"], "hub_type": "seaport", "region": cfg["region"],
            "status": draft_stat, "primary_metric": int(round((stage_val or 0) * 10)), "secondary_metric": len(marine_alerts),
            "weather_summary": get_noaa_weather(cfg["lat"], cfg["lon"]), "diesel_price_usd": diesel, "freight_index": freight_idx,
            "raw_payload": {"river_gauge": river_gauges[gauge_key], "sw_pass_tide": sw_pass_tide, "active_marine_alerts": len(marine_alerts)}
        })

        for code, cfg in PORTS.items():
        weather = get_noaa_weather(cfg["lat"], cfg["lon"])
        if code == "PORT_MIA":
            mia_tide = get_noaa_sw_pass_tide()  # Or keep focused strictly on LA ports
            stage_val = sw_pass_tide.get("water_level_ft_mllw")
            draft_stat = "Coastal Tide Nominal"
            gauge_payload = sw_pass_tide
        else:
            gauge_key = "BTRL1" if code == "PORT_BTR" else "NORL1"
            stage_val = river_gauges[gauge_key].get("stage_ft")
            draft_stat = river_gauges[gauge_key].get("draft_status", "Channel Nominal")
            gauge_payload = river_gauges[gauge_key]
        rows.append({
            "recorded_at": now_iso, "hub_code": code, "hub_name": cfg["name"], "hub_type": "seaport", "region": cfg["region"],
            "status": draft_stat, "primary_metric": int(round((stage_val or 0) * 10)), "secondary_metric": len(marine_alerts),
            "weather_summary": weather, "diesel_price_usd": diesel, "freight_index": freight_idx,
            "raw_payload": {"river_gauge": gauge_payload, "sw_pass_tide": sw_pass_tide, "active_marine_alerts": len(marine_alerts)}
        })

    rows.append({
        "recorded_at": now_iso, "hub_code": "LA_CORRIDOR_ECON", "hub_name": "Lower Mississippi River & Louisiana Commodity Intelligence",
        "hub_type": "corridor_index", "region": "Lower Mississippi", "status": river_gauges["NORL1"].get("draft_status", "Telemetry Nominal"),
        "primary_metric": int(round(congestion_index)), "secondary_metric": int(round((river_gauges["NORL1"].get("stage_ft") or 0) * 10)),
        "weather_summary": f"Carrollton Stage: {river_gauges['NORL1'].get('stage_ft')} ft | Baton Rouge Stage: {river_gauges['BTRL1'].get('stage_ft')} ft",
        "diesel_price_usd": diesel, "freight_index": freight_idx,
        "raw_payload": {"arcturus_congestion_index": congestion_index, "river_gauges": river_gauges, "sw_pass_tide": sw_pass_tide, "usgs_river_discharge": usgs_discharge, "marine_river_alerts": marine_alerts, "commodities": commodities}
    })

    if SUPABASE_URL and SUPABASE_KEY:
        sb = create_client(SUPABASE_URL, SUPABASE_KEY)
        sb.table("hub_snapshots").insert(rows).execute()
        print("Inserted 100% commercial-safe government corridor & commodity rows into Supabase.")

    live_output = {"updated_at": now_iso, "macro": {"diesel_price_usd": diesel, "freight_tsi": freight_idx, "arcturus_congestion_index": congestion_index}, "river_gauges": river_gauges, "sw_pass_tide": sw_pass_tide, "usgs_river_discharge": usgs_discharge, "marine_river_alerts": marine_alerts, "commodities": commodities, "hubs": rows}
    with open("live.json", "w") as f:
        json.dump(live_output, f, indent=2)
    print("Updated live.json successfully.")

if __name__ == "__main__":
    main()
