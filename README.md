<div align="center">

# Vigilo Cloud Geo Server (`vigilo-geo-server`)

Central Cloud Geospatial Camera Registry, Passenger GPS Router, and Media Relay Coordinator bridging on-premise **Vigilo Edge Servers** (`vigilo-edge-api`) with public client applications ([`vigilo-user-interface`](https://github.com/vigilo-hq/vigilo-user-interface) and [`vigilo-user-app`](https://github.com/vigilo-hq/vigilo-user-app)).

---

## Architecture Overview

</div>

<div align="left">

```
 +-------------------------------------------------------------------------+
 |                       Vigilo Cloud Geo Server                           |
 |                                                                         |
 |  +--------------------+   +-----------------------+   +---------------+ |
 |  | Inbound WS Manager |   | Geospatial Store      |   | Idle Stream   | |
 |  |  (WS /ws/edge)     |   | (In-Memory / Redis)   |   | Reaper (30s)  | |
 |  +---------^----------+   +-----------^-----------+   +-------^-------+ |
 +------------|--------------------------|-----------------------|---------+
              | Reverse Tunnel           | GPS Query             | Heartbeat
 +------------v----------+   +-----------v-----------+   +-------v-------+
 |   Vigilo Edge Server  |   |   Passenger Web App   |   |  Android App  |
 |   (On-Premise LAN)    |   |  (Desktop / Mobile)   |   |  (Native M3)  |
 +-----------------------+   +-----------------------+   +---------------+
```

</div>

<div align="center">

**Reverse Outbound WebSocket (`WS /ws/edge`)**<br/>
On-premise Edge Servers inside facility LANs establish outbound TLS WebSocket connections authenticated via `Authorization: Bearer <EDGE_API_KEY>`. Pushes initial `register_node`, 1Hz `telemetry_batch`, and immediate `camera_updated` / `camera_removed` events. Receives `start_stream` and `stop_stream` commands over the same socket without requiring open inbound firewall ports.

<br/>

**Geospatial Nearest-Camera Matching (`GET /api/nearest-camera`)**<br/>
Matches incoming WGS84 coordinates to the nearest active camera within an enforced 500-meter geofence radius. Applies a 15-meter geo-hysteresis buffer around `current_cam_id` to prevent rapid, erratic feed switching while walking. Automatically triggers `start_stream` on the appropriate edge node when an authorized passenger enters proximity.

<br/>

**Strict Proximity Access Control and Token Gating**<br/>
`/api/cameras` requires `lat` and `lon` query parameters; requests without coordinates or from outside the geofence receive zero cameras. Issues short-lived HMAC-SHA256 signed stream tokens (60s TTL). `/api/cameras/{cam_id}/stream` strictly verifies that the requester is within the 500-meter radius or presents a valid token. Requesters from outside the geofence (e.g. 100km away) are rejected with `403 Forbidden`.

<br/>

**Automated Idle Stream Reaper**<br/>
A background coroutine inspects passenger heartbeats every 5 seconds. If an edge camera receives no passenger heartbeats for 30 seconds, the server dispatches a `stop_stream` command to the edge node, conserving bandwidth and GPU load.

---

## API Reference

### Health and Status
`GET /`: Service sitemap, connected edge node count, and system status.<br/>
`GET /health`: Healthcheck endpoint for Render / Kubernetes uptime probes.<br/>
`GET /favicon.ico`: 204 No Content response.

### Geospatial Camera Discovery
`GET /api/cameras`: Returns active public cameras within the passenger's geofence radius.<br/>
`GET /api/nearest-camera`: Matches passenger GPS coordinates to the single closest active camera.

### Stream Relay and Heartbeat
`GET /api/cameras/{cam_id}/stream`: Relays live annotated MJPEG frames pushed from the on-premise Edge Server.<br/>
`POST /api/cameras/{cam_id}/heartbeat`: Refreshes the 30-second idle stream reaper timer.

### Reverse Edge WebSocket Tunnel
`WS /ws/edge`: Reverse outbound WebSocket endpoint for on-premise Edge Servers.<br/>
Messages: `register_node`, `telemetry_batch`, `camera_updated`, `camera_removed`, `video_frame`, `start_stream`, `stop_stream`.

---

## Configuration Reference

| Variable | Default | Description |
| :---: | :---: | :---: |
| `HOST` | `0.0.0.0` | Network interface to bind. |
| `PORT` | `8001` | Server port (overridden by `$PORT` on Render). |
| `EDGE_API_KEYS` | `vigilo-dev-edge-key` | Comma-separated list of valid Bearer tokens for edge servers. |
| `REDIS_URL` | `""` | Redis connection URL (`redis://...`). Falls back to in-memory store if empty. |
| `GEO_DEFAULT_RADIUS_METERS` | `500.0` | Default passenger search radius in meters. |
| `GEO_MAX_RADIUS_METERS` | `2000.0` | Hard cap on client-requested search radius. |
| `GEO_HYSTERESIS_METERS` | `15.0` | Hysteresis retention buffer to prevent camera flapping while walking. |
| `STREAM_TOKEN_TTL_SECONDS` | `60` | HMAC stream token validity period in seconds. |
| `STREAM_IDLE_TIMEOUT_SECONDS` | `30.0` | Idle timeout before reaper issues `stop_stream` to edge server. |
| `REAPER_INTERVAL_SECONDS` | `5.0` | Frequency of reaper background sweep in seconds. |

---

## Local Development

</div>

<div align="left">

```bash
# 1. Create and activate virtual environment
python3 -m venv venv
source venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start local development server
uvicorn main:app --host 0.0.0.0 --port 8001 --reload
```

</div>

<div align="center">

---

Part of the **[Vigilo](https://github.com/vigilo-hq)** ecosystem.

</div>
