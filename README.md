# Vigilo Cloud Geo Server (`vigilo-geo-server`)

Cloud routing, geospatial camera registry, and stream relay coordinator bridging on-premise **Vigilo Edge Servers** (`vigilo-edge-api`) with the public **Next.js User Frontend** (`vigilo-user-interface`).

## Architecture

1. **Reverse Outbound WebSocket (`WS /ws/edge`)**:
   - On-premise Edge Servers inside station LANs initiate outbound `ws://` / `wss://` connections authenticated via `Authorization: Bearer <EDGE_API_KEY>`.
   - Pushes initial `register_node`, 1Hz `telemetry_batch`, and immediate `camera_updated` / `camera_removed` events.
   - Receives `{"action": "start_stream" | "stop_stream", "cam_id": "..."}` commands over the same socket.
2. **Geospatial Nearest-Camera API (`GET /api/nearest-camera`)**:
   - Filters strictly to `active == True` and `is_public == True` cameras.
   - Applies a **15-meter geo-hysteresis buffer** around `current_cam_id` to prevent rapid feed switching while walking.
   - Triggers `start_stream` on demand and returns live crowd surge status plus MediaMTX **WebRTC (WHEP)** and **LL-HLS** playback URLs.
3. **Idle Stream Reaper**:
   - Background loop checks passenger heartbeats every 5 seconds and issues `stop_stream` if a camera has no passenger queries/heartbeats for 30 seconds.

---

## Deploy to Render (Cloud Hosting)

The repository includes a [render.yaml](file:///home/bimbok/shared/code/working_on/vigilo-geo-server/render.yaml) specification file for instant Render deployment.

### Method A: Connect via Render Dashboard (Recommended)

1. Log in to [Render Dashboard](https://dashboard.render.com).
2. Click **New +** -> **Web Service**.
3. Select your repository: `kodo-kaze/vigilo-geo-server`.
4. Configure service settings:
   - **Name**: `vigilo-geo-server`
   - **Language / Runtime**: `Python 3`
   - **Branch**: `main`
   - **Region**: Any (e.g. `Oregon (US West)` or closest to your deployment)
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `uvicorn main:app --host 0.0.0.0 --port $PORT`
   - **Instance Type**: `Free` (or higher)
5. Under **Advanced**:
   - **Health Check Path**: `/health`
   - **Auto-Deploy**: `Yes`
6. Under **Environment Variables**:
   - `EDGE_API_KEY`: `vigilo-dev-edge-key` (or your secret key shared with on-premise edge servers)
   - `CORS_ORIGINS`: `*`
   - `GEO_HYSTERESIS_METERS`: `15.0`
   - `STREAM_IDLE_TIMEOUT_SECONDS`: `30.0`
   - `REAPER_INTERVAL_SECONDS`: `5.0`
   - `REDIS_URL`: *(Leave empty to run in-memory, or enter Redis connection URL if using Redis)*
7. Click **Create Web Service**.

Once deployed, Render provides your public URL:
`https://<your-service-name>.onrender.com`

---

## Connecting Edge & Frontend to Render

### 1. Point the On-Premise Edge Server (`vigilo-edge-api`)
In your edge server environment or `.env`:
```bash
GEO_SERVER_WS_URL=wss://<your-service-name>.onrender.com/ws/edge
EDGE_API_KEY=vigilo-dev-edge-key
```
Restart the edge server:
```bash
./start.sh
```
The edge server will establish an outbound TLS WebSocket link `[Connected to Geo Server]` with zero inbound port forwarding required!

### 2. Point the Passenger Frontend (`vigilo-user-interface`)
In `vigilo-user-interface/.env.local`:
```bash
GEO_SERVER_URL=https://<your-service-name>.onrender.com
```

---

## Quick Start (Local Development)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

./start.sh
# Server starts on http://localhost:8001
```

## Running Tests

```bash
pytest tests/
```
