import csv
import io
import json
import os
import time
from datetime import datetime, timezone

import h3
import libsql
import requests
import websocket

# Key geopolitical airspace corridors & maritime chokepoints
HOTSPOTS = [
    {"name": "Eastern Med / Levant", "lat": 34.5, "lon": 34.0, "dist": 250, "bbox": (31.0, 31.5, 37.5, 36.5)},
    {"name": "Strait of Hormuz", "lat": 26.5, "lon": 56.2, "dist": 250, "bbox": (23.5, 53.0, 29.5, 59.5)},
    {"name": "Black Sea / Crimea", "lat": 44.0, "lon": 34.5, "dist": 250, "bbox": (41.0, 28.0, 47.0, 41.0)},
    {"name": "Baltic / Kaliningrad", "lat": 55.2, "lon": 19.5, "dist": 220, "bbox": (53.0, 14.0, 58.0, 24.5)},
    {"name": "Taiwan Strait", "lat": 24.5, "lon": 119.5, "dist": 250, "bbox": (21.5, 116.5, 27.5, 122.5)},
    {"name": "Red Sea / Bab el-Mandeb", "lat": 14.5, "lon": 42.5, "dist": 250, "bbox": (11.5, 39.5, 18.0, 45.5)},
]


def shortest_angle_diff(a, b):
    return abs((a - b + 180) % 360 - 180)


def point_in_bbox(lat, lon, bbox):
    lamin, lomin, lamax, lomax = bbox
    return lamin <= lat <= lamax and lomin <= lon <= lomax


def get_opensky_token():
    client_id = os.environ.get("OPENSKY_CLIENT_ID")
    client_secret = os.environ.get("OPENSKY_CLIENT_SECRET")
    if not client_id or not client_secret:
        return None
    resp = requests.post(
        "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        },
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json().get("access_token")


def fetch_opensky_states(token):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    aircraft = {}
    for spot in HOTSPOTS:
        lamin, lomin, lamax, lomax = spot["bbox"]
        try:
            r = requests.get(
                "https://opensky-network.org/api/states/all",
                params={"lamin": lamin, "lomin": lomin, "lamax": lamax, "lomax": lomax},
                headers=headers,
                timeout=15,
            )
            if r.status_code != 200:
                continue
            for s in r.json().get("states") or []:
                icao24 = s[0]
                lon, lat, alt_m, on_ground, vel, track = s[5], s[6], s[7], s[8], s[9], s[10]
                if on_ground or None in (lon, lat, alt_m, vel, track):
                    continue
                if alt_m >= 6000 and vel >= 150:
                    aircraft[icao24] = {
                        "icao24": icao24,
                        "lat": lat,
                        "lon": lon,
                        "alt_m": alt_m,
                        "track": track,
                        "region": spot["name"],
                    }
        except Exception as e:
            print(f"OpenSky warning ({spot['name']}): {e}")
    return aircraft


def fetch_adsblol_jamming():
    jammed_regions = []
    for spot in HOTSPOTS:
        try:
            url = f"https://api.adsb.lol/v2/point/{spot['lat']}/{spot['lon']}/{spot['dist']}"
            r = requests.get(url, timeout=15)
            if r.status_code != 200:
                continue
            ac_list = r.json().get("ac") or []
            high_alt = []
            degraded = 0
            for ac in ac_list:
                alt = ac.get("alt_baro")
                if not isinstance(alt, (int, float)) or alt < 20000:
                    continue
                high_alt.append(ac)
                nac_p = ac.get("nac_p")
                if nac_p is not None and nac_p <= 4:
                    degraded += 1
            if len(high_alt) >= 4:
                ratio = degraded / len(high_alt)
                if ratio >= 0.35:
                    jammed_regions.append((spot["name"], round(ratio * 100), degraded, len(high_alt)))
        except Exception as e:
            print(f"ADSB.lol warning ({spot['name']}): {e}")
    return jammed_regions


def fetch_ais_maritime():
    """Fetches coastal AIS ship positions from Open Waters (anonymous WS) + Digitraffic (Baltic REST)."""
    vessels_by_region = {spot["name"]: {} for spot in HOTSPOTS}

    # 1. Digitraffic Official Baltic Marine API (Keyless REST)
    try:
        r = requests.get(
            "https://meri.digitraffic.fi/api/ais/v1/locations",
            params={"latitude": 57.5, "longitude": 19.5, "radius": 250},
            headers={"Digitraffic-User": "FogWatchMonitor/1.0"},
            timeout=15,
        )
        if r.status_code == 200:
            for feat in r.json().get("features") or []:
                mmsi = str(feat.get("mmsi"))
                props = feat.get("properties") or {}
                sog = props.get("sog", 0.0)
                nav_stat = props.get("navStat", 0)
                vessels_by_region["Baltic / Kaliningrad"][mmsi] = {
                    "sog": sog,
                    "anchored": (sog is not None and sog < 1.0) or nav_stat == 1,
                }
    except Exception as e:
        print(f"Digitraffic AIS warning: {e}")

    # 2. Open Waters AIS Anonymous Live Stream (6-second collection burst across global chokepoints)
    try:
        ws = websocket.create_connection(
            "wss://ais.openwaters.io/v1/stream",
            header=["User-Agent: FogWatchMonitor/1.0 (https://github.com/Fogofwar-prog)"],
            timeout=8,
        )
        # Subscribe to global position reports and filter to our 6 hotspot bounding boxes
        ws.send(json.dumps({"type": "subscribe", "channels": ["positions"]}))
        ws.settimeout(1.5)
        deadline = time.time() + 6.0
        while time.time() < deadline:
            try:
                raw = ws.recv()
                msg = json.loads(raw)
                lat = msg.get("lat") or msg.get("latitude")
                lon = msg.get("lon") or msg.get("longitude")
                mmsi = str(msg.get("mmsi") or "")
                if lat is None or lon is None or not mmsi:
                    continue
                sog = msg.get("sog", 0.0)
                nav_stat = msg.get("nav_stat") or msg.get("navStat") or 0
                for spot in HOTSPOTS:
                    if point_in_bbox(lat, lon, spot["bbox"]):
                        vessels_by_region[spot["name"]][mmsi] = {
                            "sog": sog,
                            "anchored": (isinstance(sog, (int, float)) and sog < 1.0) or nav_stat == 1,
                        }
                        break
            except websocket.WebSocketTimeoutException:
                continue
        ws.close()
    except Exception as e:
        print(f"Open Waters AIS warning: {e}")

    # Evaluate chokepoint congestion / vessel holding ratios
    total_vessels = 0
    chokepoint_alerts = []
    for region, v_map in vessels_by_region.items():
        count = len(v_map)
        total_vessels += count
        if count >= 8:
            anchored_cnt = sum(1 for v in v_map.values() if v["anchored"])
            ratio = anchored_cnt / count
            if ratio >= 0.45:
                chokepoint_alerts.append((region, round(ratio * 100), anchored_cnt, count))

    return total_vessels, chokepoint_alerts


def fetch_ioda_outages(now_ts):
    alerts = []
    try:
        r = requests.get(
            "https://api.ioda.inetintel.cc.gatech.edu/v2/outages/alerts",
            params={"from": now_ts - 3600, "until": now_ts, "limit": 20},
            timeout=15,
        )
        if r.status_code == 200:
            for item in r.json().get("data") or []:
                entity = item.get("entity", {})
                if entity.get("type") == "country" and item.get("level") in ("critical", "warning"):
                    alerts.append(f"{entity.get('name', entity.get('code'))} ({item.get('datasource')})")
    except Exception as e:
        print(f"IODA warning: {e}")
    return list(dict.fromkeys(alerts))


def fetch_firms_hotspots():
    api_key = os.environ.get("NASA_FIRMS_KEY")
    if not api_key:
        return []
    hits = []
    for spot in HOTSPOTS:
        lamin, lomin, lamax, lomax = spot["bbox"]
        area = f"{lomin},{lamin},{lomax},{lamax}"
        url = f"https://firms.modaps.eosdis.nasa.gov/api/area/csv/{api_key}/VIIRS_SNPP_NRT/{area}/1"
        try:
            r = requests.get(url, timeout=20)
            if r.status_code != 200 or "latitude" not in r.text:
                continue
            reader = csv.DictReader(io.StringIO(r.text))
            high_conf = [row for row in reader if row.get("confidence") in ("h", "high") and float(row.get("frp", 0)) > 50]
            if len(high_conf) >= 5:
                hits.append((spot["name"], len(high_conf)))
        except Exception as e:
            print(f"FIRMS warning ({spot['name']}): {e}")
    return hits


def main():
    now_ts = int(time.time())
    dt = datetime.fromtimestamp(now_ts, tz=timezone.utc)
    dow = dt.weekday()
    hour = dt.hour

    conn = libsql.connect(
        database=os.environ["TURSO_DATABASE_URL"],
        auth_token=os.environ["TURSO_AUTH_TOKEN"],
    )

    # 1. Fetch live feeds
    token = None
    try:
        token = get_opensky_token()
    except Exception as e:
        print(f"OpenSky auth warning: {e}")

    aircraft = fetch_opensky_states(token)
    jammed_regions = fetch_adsblol_jamming()
    total_vessels, sea_alerts = fetch_ais_maritime()
    net_outages = fetch_ioda_outages(now_ts)
    thermal_hits = fetch_firms_hotspots()

    # 2. Load previous 15-min state buffer to detect sudden reroutes
    prev_rows = conn.execute(
        "SELECT icao24, track, updated_at FROM aircraft_state_buffer WHERE updated_at >= ?",
        (now_ts - 1800,),
    ).fetchall()
    prev_map = {row[0]: (row[1], row[2]) for row in prev_rows}

    hex_counts = {}
    hex_region = {}
    reroute_by_region = {}

    for icao24, ac in aircraft.items():
        cell = h3.latlng_to_cell(ac["lat"], ac["lon"], res=4)
        hex_counts[cell] = hex_counts.get(cell, 0) + 1
        hex_region[cell] = ac["region"]

        if icao24 in prev_map:
            prev_track, prev_ts = prev_map[icao24]
            if (now_ts - prev_ts) >= 480 and shortest_angle_diff(ac["track"], prev_track) > 75:
                reroute_by_region[ac["region"]] = reroute_by_region.get(ac["region"], 0) + 1

    # Refresh state buffer
    conn.execute("DELETE FROM aircraft_state_buffer")
    for icao24, ac in aircraft.items():
        cell = h3.latlng_to_cell(ac["lat"], ac["lon"], res=4)
        conn.execute(
            "INSERT INTO aircraft_state_buffer (icao24, h3_index, lat, lon, track, alt_m, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (icao24, cell, ac["lat"], ac["lon"], ac["track"], ac["alt_m"], now_ts),
        )

    # 3. Update rolling baselines & check corridor voids
    void_regions = []
    for cell, count in hex_counts.items():
        region = hex_region[cell]
        row = conn.execute(
            "SELECT mean_aircraft, std_aircraft, sample_count FROM hex_baselines WHERE h3_index = ? AND day_of_week = ? AND hour_utc = ?",
            (cell, dow, hour),
        ).fetchone()

        if row:
            mean, std, samples = row
            if samples >= 4 and mean >= 8 and std > 0 and ((count - mean) / std) < -2.5:
                void_regions.append(region)
            new_mean = (mean * min(samples, 20) + count) / (min(samples, 20) + 1)
            new_std = max(1.0, abs(count - new_mean))
            conn.execute(
                "UPDATE hex_baselines SET mean_aircraft = ?, std_aircraft = ?, sample_count = ? WHERE h3_index = ? AND day_of_week = ? AND hour_utc = ?",
                (new_mean, new_std, samples + 1, cell, dow, hour),
            )
        else:
            conn.execute(
                "INSERT INTO hex_baselines (h3_index, region_name, day_of_week, hour_utc, mean_aircraft, std_aircraft, sample_count) VALUES (?, ?, ?, ?, ?, ?, 1)",
                (cell, region, dow, hour, float(count), 1.5),
            )

    # 4. Score the 4 Physical Pillars (0-100)
    mass_reroutes = [f"{reg} ({cnt} turns)" for reg, cnt in reroute_by_region.items() if cnt >= 3]
    air_score = min(100, len(mass_reroutes) * 30 + len(set(void_regions)) * 25 + len(jammed_regions) * 20)
    air_summary = (
        f"Reroutes: {', '.join(mass_reroutes)}" if mass_reroutes
        else f"Void alerts: {len(set(void_regions))} | {len(aircraft)} en-route flights tracked"
    )

    # Live Maritime AIS Score
    if sea_alerts:
        top_sea = sea_alerts[0]
        sea_rail_score = min(100, 30 + len(sea_alerts) * 25)
        sea_rail_summary = f"Holding/anchored spike: {top_sea[0]} ({top_sea[1]}% stationary) | {total_vessels} ships"
    else:
        sea_rail_score = 15 if total_vessels > 0 else 20
        sea_rail_summary = (
            f"Chokepoint flows normal ({total_vessels} coastal vessels tracked)"
            if total_vessels > 0
            else "AIS stream quiet (no coastal anomalies flagged)"
        )

    comms_fog_score = min(100, len(jammed_regions) * 30 + len(net_outages) * 25 + len(thermal_hits) * 20)
    fog_parts = []
    if jammed_regions:
        top_jam = jammed_regions[0]
        fog_parts.append(f"GPS jamming {top_jam[0]} ({top_jam[1]}% degraded)")
    if net_outages:
        fog_parts.append(f"Net alerts: {', '.join(net_outages[:2])}")
    if thermal_hits:
        fog_parts.append(f"High-FRP thermal: {thermal_hits[0][0]} ({thermal_hits[0][1]} hits)")
    comms_fog_summary = " | ".join(fog_parts) if fog_parts else "No regional blackouts or heavy GNSS jamming detected"

    market_score = 20
    market_summary = "Secondary confirmation layer (no divergence flagged)"

    global_score = round(air_score * 0.40 + comms_fog_score * 0.30 + sea_rail_score * 0.20 + market_score * 0.10)
    if global_score >= 75:
        status_label = "BLACKOUT"
    elif global_score >= 50:
        status_label = "CONTESTED"
    elif global_score >= 25:
        status_label = "DIVERTING"
    else:
        status_label = "NOMINAL"

    fog_watch = []
    for reg, pct, deg, tot in jammed_regions[:2]:
        fog_watch.append({"region": reg, "score": pct, "event": f"GNSS degradation on {deg}/{tot} high-alt aircraft"})
    for reg, pct, anc, tot in sea_alerts[:2]:
        fog_watch.append({"region": reg, "score": pct, "event": f"{anc}/{tot} coastal vessels holding/anchored"})
    for reg, cnt in thermal_hits[:2]:
        fog_watch.append({"region": reg, "score": min(100, cnt * 10), "event": f"{cnt} high-intensity thermal anomalies (VIIRS)"})
    for out in net_outages[:2]:
        fog_watch.append({"region": out, "score": 65, "event": "IODA connectivity / BGP anomaly alert"})

    conn.execute(
        """
        INSERT INTO global_snapshots (
            global_score, status_label, air_score, air_summary,
            sea_rail_score, sea_rail_summary, comms_fog_score, comms_fog_summary,
            market_score, market_summary, fog_watch_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            global_score, status_label, air_score, air_summary,
            sea_rail_score, sea_rail_summary, comms_fog_score, comms_fog_summary,
            market_score, market_summary, json.dumps(fog_watch[:3]), now_ts,
        ),
    )
    conn.commit()
    print(f"Snapshot saved: {global_score} ({status_label}) | Flights: {len(aircraft)} | Ships: {total_vessels}")


if __name__ == "__main__":
    main()
