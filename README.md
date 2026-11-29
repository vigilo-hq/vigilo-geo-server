# Vigilo Cloud Geo Server (`vigilo-geo-server`)

Central Cloud Geospatial Camera Registry, Passenger GPS Router, and Media Relay Coordinator bridging on-premise **Vigilo Edge Servers** (`vigilo-edge-api`) with public client applications ([`vigilo-user-interface`](https://github.com/vigilo-hq/vigilo-user-interface) and [`vigilo-user-app`](https://github.com/vigilo-hq/vigilo-user-app)).

---

## Architecture Overview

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

1. **Reverse Outbound WebSocket (`WS /ws/edge`)**:
   - On-premise Edge Servers inside facility LANs establish outbound TLS WebSocket connections authenticated via `Authorization: Bearer <EDGE_API_KEY>`.
   - Pushes initial `register_node`, 1Hz `telemetry_batch`, and immediate `camera_updated` / `camera_removed` events.
   - Receives `{"action": "start_stream" | "stop_stream", "cam_id": "..."}` commands over the same socket without requiring open inbound firewall ports.
2. **Geospatial Nearest-Camera Matching (`GET /api/nearest-camera`)**:
   - Matches incoming WGS84 coordinates to the nearest active camera within an enforced **500-meter geofence** radius.
   - Applies a **15-meter geo-hysteresis buffer** around `current_cam_id` to prevent rapid, erratic feed switching while a pedestrian is walking.
   - Automatically triggers `start_stream` on the appropriate edge node when an authorized passenger enters proximity.
3. **Strict Proximity Access Control and Token Gating**:
   - `/api/cameras` requires `lat` and `lon` query parameters; requests without coordinates or from outside the geofence receive zero cameras.
   - Issues short-lived HMAC-SHA256 signed stream tokens (`60s` TTL).
   - `/api/cameras/{cam_id}/stream` strictly verifies that the requester is within the 500-meter radius or presents a valid token. Requesters from outside the geofence (e.g. 100km away) are rejected with `403 Forbidden`.
4. **Automated Idle Stream Reaper**:
   - A background coroutine inspects passenger heartbeats every 5 seconds.
   - If an edge camera receives no passenger heartbeats for 30 seconds, the server dispatches a `stop_stream` command to the edge node, conserving bandwidth and GPU load.

---

## API Reference

### Health and Status
- `GET /`: Service sitemap, connected edge node count, and system status.
- `GET /health`: Healthcheck endpoint for Render / Kubernetes uptime probes.
- `GET /favicon.ico`: 204 No Content response.

### Geospatial Camera Discovery
- `GET /api/cameras`: Returns active public cameras within the passenger's geofence radius.
  - Query Parameters:
    - `lat` (float, required): Passenger latitude (-90.0 to 90.0).
    - `lon` (float, required): Passenger longitude (-180.0 to 180.0).
    - `radius_m` (float, optional): Desired search radius in meters (server-capped to 2000m max; defaults to 500m).
  - Returns: Array of matching cameras with distance in meters, live crowd dynamics, and proximity-scoped playback URLs with HMAC stream tokens.

- `GET /api/nearest-camera`: Matches passenger GPS coordinates to the single closest active camera.
  - Query Parameters:
    - `lat` (float, required): Passenger latitude.
    - `lon` (float, required): Passenger longitude.
    - `current_cam_id` (string, optional): Currently viewed camera ID for 15-meter hysteresis retention.
    - `radius_m` (float, optional): Max search radius (default 500m).
  - Returns: 200 OK with camera details and stream token, or 404 Not Found if no cameras are within range.

### Stream Relay and Heartbeat
- `GET /api/cameras/{cam_id}/stream`: Relays live annotated MJPEG frames pushed from the on-premise Edge Server.
  - Query Parameters:
    - `lat`, `lon` (float, optional): User coordinates for on-the-fly geofence validation.
    - `token` (string, optional): Short-lived HMAC token issued by `/api/nearest-camera`.
  - Security: Access is denied with `403 Forbidden` if coordinates are outside 500m or token is invalid/expired.
- `POST /api/cameras/{cam_id}/heartbeat`: Refreshes the 30-second idle stream reaper timer.
  - Query Parameters: `lat`, `lon`, `token`.

### Reverse Edge WebSocket Tunnel
- `WS /ws/edge`: Reverse outbound WebSocket endpoint for on-premise Edge Servers.
  - Headers: `Authorization: Bearer <EDGE_API_KEY>`, `x-edge-node-id: <NODE_ID>`.
  - Protocol Messages:
    - `register_node`: Edge node registration with station name and camera list.
    - `telemetry_batch`: 1Hz batch crowd metrics (headcount, density, surge probability).
    - `camera_updated` / `camera_removed`: Dynamic camera lifecycle events.
    - `video_frame`: Base64-encoded JPEG video frame relay.
    - `start_stream` / `stop_stream`: Inbound commands dispatched from cloud to edge node.

---

## Deploy to Render (Cloud Hosting)

This repository includes a `render.yaml` blueprint specification for instant deployment on [Render](https://render.com).

### Deployment Steps:
1. Log in to the [Render Dashboard](https://dashboard.render.com).
2. Click **New +** -> **Web Service**.
3. Connect your repository: `vigilo-hq/vigilo-geo-server`.
4. Configure service parameters:
   - **Environment**: `Python 3`
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `uvicorn main:app --host 0.0.0.0 --port $PORT`
   - **Health Check Path**: `/health`
5. Set Environment Variables:
   - `EDGE_API_KEY`: Secret API key shared with on-premise edge installations.
   - `CORS_ORIGINS`: `*` (or specific client domains).
   - `GEO_DEFAULT_RADIUS_METERS`: `500.0`
   - `GEO_MAX_RADIUS_METERS`: `2000.0`
   - `STREAM_TOKEN_TTL_SECONDS`: `60`
   - `STREAM_IDLE_TIMEOUT_SECONDS`: `30.0`
   - `REAPER_INTERVAL_SECONDS`: `5.0`
   - `REDIS_URL`: Optional Redis connection string for multi-instance horizontal scaling.

---

## Configuration Reference

| Variable | Default | Description |
|---|---|---|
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

```bash
# 1. Create and activate virtual environment
python3 -m venv venv
source venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start local development server
uvicorn main:app --host 0.0.0.0 --port 8001 --reload
```

---

Part of the **[Vigilo](https://github.com/vigilo-hq)** ecosystem.
