import asyncio
import sys
from pathlib import Path
import time
import unittest

from fastapi.testclient import TestClient

GEO_DIR = Path(__file__).resolve().parent.parent
if str(GEO_DIR) not in sys.path:
    sys.path.insert(0, str(GEO_DIR))

from main import create_app  # noqa: E402
from geo_store import haversine_meters  # noqa: E402


class GeoServerTestCase(unittest.TestCase):
    def setUp(self):
        self.app = create_app(
            redis_url="",
            hysteresis_meters=15.0,
            default_radius_meters=500.0,
            max_radius_meters=2000.0,
            stream_token_secret="test-geo-secret",
            idle_timeout_seconds=0.3,
            reaper_interval_seconds=0.1,
        )

    def test_root_and_health_endpoints(self):
        with TestClient(self.app) as client:
            res = client.get("/")
            self.assertEqual(res.status_code, 200)
            data = res.json()
            self.assertEqual(data.get("service"), "Vigilo Cloud Geo Server")
            self.assertIn("endpoints", data)

            res = client.get("/health")
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.json().get("status"), "healthy")

    def test_ws_auth_rejected_for_invalid_token(self):
        with TestClient(self.app) as client:
            with self.assertRaises(Exception):
                with client.websocket_connect(
                    "/ws/edge",
                    headers={"Authorization": "Bearer wrong-key"},
                ) as ws:
                    ws.receive_json()

    def test_nearest_camera_filtering_hysteresis_and_stream_commands(self):
        with TestClient(self.app) as client:
            with client.websocket_connect(
                "/ws/edge",
                headers={"Authorization": "Bearer vigilo-dev-edge-key"},
            ) as ws:
                ws.send_json({
                    "type": "register_node",
                    "edge_node_id": "sealdah-hub-01",
                    "station_name": "Sealdah Hub",
                    "cameras": [
                        {
                            "cam_id": "cam-private",
                            "name": "Internal Gate",
                            "zone": "Staff Only",
                            "lat": 22.567500,
                            "lon": 88.370500,
                            "is_public": False,
                            "active": True,
                        },
                        {
                            "cam_id": "cam-inactive",
                            "name": "Standby Gate",
                            "zone": "Platform 3",
                            "lat": 22.567505,
                            "lon": 88.370505,
                            "is_public": True,
                            "active": False,
                        },
                        {
                            "cam_id": "cam-a",
                            "name": "Concourse North",
                            "zone": "Concourse",
                            "lat": 22.567500,
                            "lon": 88.370500,
                            "is_public": True,
                            "active": True,
                        },
                        {
                            "cam_id": "cam-b",
                            "name": "Concourse South",
                            "zone": "Concourse South",
                            "lat": 22.567770,  # ~30m north of cam-a
                            "lon": 88.370500,
                            "is_public": True,
                            "active": True,
                        },
                    ],
                })
                ack = ws.receive_json()
                self.assertEqual(ack["type"], "ack")

                # Push telemetry update
                ws.send_json({
                    "type": "telemetry_batch",
                    "edge_node_id": "sealdah-hub-01",
                    "cameras": [
                        {
                            "cam_id": "cam-a",
                            "is_crowd": True,
                            "crowd_probability": 0.87,
                            "person_count": 42,
                            "people_per_megapixel": 34.5,
                            "dense_clusters_count": 2,
                            "is_public": True,
                            "active": True,
                        }
                    ],
                })

                # Query near cam-a -> must ignore cam-private & cam-inactive, return cam-a and emit start_stream
                resp = client.get("/api/nearest-camera", params={"lat": 22.567500, "lon": 88.370500})
                self.assertEqual(resp.status_code, 200)
                data = resp.json()
                self.assertTrue(data["matched"])
                self.assertEqual(data["cam_id"], "cam-a")
                self.assertTrue(data["is_crowd"])
                self.assertEqual(data["person_count"], 42)
                self.assertIn("sealdah-hub-01/cam-a", data["webrtc_whep_url"])
                self.assertIn("sealdah-hub-01/cam-a", data["hls_url"])

                cmd = ws.receive_json()
                self.assertEqual(cmd, {"action": "start_stream", "cam_id": "cam-a"})

                # Walk slightly closer to cam-b (~10m closer to cam-b than cam-a -> within 15m hysteresis)
                # Distance between cam-a and cam-b is ~30m; midpoint is ~22.567635. At 22.567660:
                d_a = haversine_meters(22.567660, 88.370500, 22.567500, 88.370500)
                d_b = haversine_meters(22.567660, 88.370500, 22.567770, 88.370500)
                self.assertLess(d_b, d_a)
                self.assertLessEqual(d_a - d_b, 15.0)

                resp_hyst = client.get(
                    "/api/nearest-camera",
                    params={"lat": 22.567660, "lon": 88.370500, "current_cam_id": "cam-a"},
                )
                self.assertEqual(resp_hyst.status_code, 200)
                hyst_data = resp_hyst.json()
                self.assertEqual(hyst_data["cam_id"], "cam-a")
                self.assertTrue(hyst_data["hysteresis_retained"])

                # Walk right next to cam-b (exceeds 15m hysteresis) -> switches to cam-b
                resp_switch = client.get(
                    "/api/nearest-camera",
                    params={"lat": 22.567770, "lon": 88.370500, "current_cam_id": "cam-a"},
                )
                self.assertEqual(resp_switch.status_code, 200)
                self.assertEqual(resp_switch.json()["cam_id"], "cam-b")
                self.assertFalse(resp_switch.json()["hysteresis_retained"])

                cmd_b = ws.receive_json()
                self.assertEqual(cmd_b, {"action": "start_stream", "cam_id": "cam-b"})

                # Flip cam-b is_public to False -> Geo Server emits stop_stream immediately
                ws.send_json({
                    "type": "camera_updated",
                    "edge_node_id": "sealdah-hub-01",
                    "camera": {
                        "cam_id": "cam-b",
                        "is_public": False,
                        "active": True,
                        "is_streaming_to_cloud": True,
                    },
                })
                stop_cmd = ws.receive_json()
                self.assertEqual(stop_cmd, {"action": "stop_stream", "cam_id": "cam-b"})

    def test_idle_stream_reaper_stops_unwatched_stream(self):
        with TestClient(self.app) as client:
            with client.websocket_connect(
                "/ws/edge",
                headers={"Authorization": "Bearer vigilo-dev-edge-key"},
            ) as ws:
                ws.send_json({
                    "type": "register_node",
                    "edge_node_id": "sealdah-hub-01",
                    "station_name": "Sealdah Hub",
                    "cameras": [
                        {
                            "cam_id": "cam-reap",
                            "name": "Gate 1",
                            "zone": "Gate",
                            "lat": 22.5675,
                            "lon": 88.3705,
                            "is_public": True,
                            "active": True,
                        }
                    ],
                })
                ws.receive_json()  # ack

                resp = client.get("/api/nearest-camera", params={"lat": 22.5675, "lon": 88.3705})
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(ws.receive_json(), {"action": "start_stream", "cam_id": "cam-reap"})

                # Wait past idle_timeout_seconds (0.3s) + reaper sweep (0.1s)
                time.sleep(0.55)
                reap_cmd = ws.receive_json()
                self.assertEqual(reap_cmd, {"action": "stop_stream", "cam_id": "cam-reap"})

    def test_reverse_websocket_video_frame_relay_stream(self):
        import base64
        with TestClient(self.app) as client:
            with client.websocket_connect(
                "/ws/edge",
                headers={"Authorization": "Bearer vigilo-dev-edge-key"},
            ) as ws:
                ws.send_json({
                    "type": "register_node",
                    "edge_node_id": "sealdah-hub-01",
                    "station_name": "Sealdah Hub",
                    "cameras": [
                        {
                            "cam_id": "cam-stream",
                            "name": "Platform Stream",
                            "zone": "Platform 1",
                            "lat": 22.5675,
                            "lon": 88.3705,
                            "is_public": True,
                            "active": True,
                        }
                    ],
                })
                ws.receive_json()

                dummy_jpeg = b"\xff\xd8\xff\xe0\x00\x10JFIFdummy"
                ws.send_json({
                    "type": "video_frame",
                    "edge_node_id": "sealdah-hub-01",
                    "cam_id": "cam-stream",
                    "frame_base64": base64.b64encode(dummy_jpeg).decode("ascii"),
                })

                # Unauthenticated / unlocated stream access must be rejected
                unlocated = client.get("/api/cameras/cam-stream/stream")
                self.assertEqual(unlocated.status_code, 403)

                # Remote user (~100km north) must be rejected
                remote = client.get(
                    "/api/cameras/cam-stream/stream",
                    params={"lat": 23.4675, "lon": 88.3705},
                )
                self.assertEqual(remote.status_code, 403)

                # Nearby user gets a proximity-scoped stream URL with token
                nearest = client.get(
                    "/api/nearest-camera",
                    params={"lat": 22.5675, "lon": 88.3705},
                )
                self.assertEqual(nearest.status_code, 200)
                stream_url = nearest.json()["stream_url"]
                self.assertIn("token=", stream_url)

                with client.stream("GET", stream_url) as resp:
                    self.assertEqual(resp.status_code, 200)
                    self.assertIn("multipart/x-mixed-replace", resp.headers.get("content-type", ""))
                    for chunk in resp.iter_bytes():
                        self.assertIn(b"--frame", chunk)
                        break

    def test_geofence_blocks_remote_users_100km_away(self):
        with TestClient(self.app) as client:
            with client.websocket_connect(
                "/ws/edge",
                headers={"Authorization": "Bearer vigilo-dev-edge-key"},
            ) as ws:
                ws.send_json({
                    "type": "register_node",
                    "edge_node_id": "place-x-hub",
                    "station_name": "Place X",
                    "cameras": [
                        {
                            "cam_id": "cam-x",
                            "name": "Camera X",
                            "zone": "Gate X",
                            "lat": 22.5675,
                            "lon": 88.3705,
                            "is_public": True,
                            "active": True,
                        },
                        {
                            "cam_id": "cam-x2",
                            "name": "Camera X2",
                            "zone": "Gate X2",
                            "lat": 22.5680,
                            "lon": 88.3705,
                            "is_public": True,
                            "active": True,
                        },
                    ],
                })
                ws.receive_json()  # ack

                # 1. /api/cameras without coordinates returns 0 cameras
                no_loc = client.get("/api/cameras")
                self.assertEqual(no_loc.status_code, 200)
                self.assertEqual(no_loc.json()["count"], 0)
                self.assertEqual(no_loc.json()["cameras"], [])

                # 2. Place Y (~100km north: ~1.0 deg lat ~ 111km) sees 0 cameras and gets 404 on nearest-camera
                y_lat, y_lon = 23.4675, 88.3705
                remote_list = client.get("/api/cameras", params={"lat": y_lat, "lon": y_lon})
                self.assertEqual(remote_list.status_code, 200)
                self.assertEqual(remote_list.json()["count"], 0)

                # Even if client tries passing a huge radius_m, server caps it to max_radius_meters (2000m)
                bypass_list = client.get(
                    "/api/cameras",
                    params={"lat": y_lat, "lon": y_lon, "radius_m": 500000},
                )
                self.assertEqual(bypass_list.status_code, 200)
                self.assertEqual(bypass_list.json()["count"], 0)

                remote_nearest = client.get(
                    "/api/nearest-camera",
                    params={"lat": y_lat, "lon": y_lon, "radius_m": 500000},
                )
                self.assertEqual(remote_nearest.status_code, 404)
                self.assertFalse(remote_nearest.json()["matched"])

                # Heartbeat from 100km away is rejected
                remote_hb = client.post(
                    "/api/cameras/cam-x/heartbeat",
                    params={"lat": y_lat, "lon": y_lon},
                )
                self.assertEqual(remote_hb.status_code, 403)

                # 3. User near X (~55m away) sees nearby cameras and receives valid stream token
                nearby_list = client.get("/api/cameras", params={"lat": 22.5679, "lon": 88.3705})
                self.assertEqual(nearby_list.status_code, 200)
                nearby_data = nearby_list.json()
                self.assertEqual(nearby_data["count"], 2)
                token_x = next(c["stream_token"] for c in nearby_data["cameras"] if c["cam_id"] == "cam-x")

                # Token bound to cam-x cannot be used to stream cam-x2
                cross_cam = client.get(f"/api/cameras/cam-x2/stream?token={token_x}")
                self.assertEqual(cross_cam.status_code, 403)

                # Heartbeat with valid token succeeds
                ok_hb = client.post(f"/api/cameras/cam-x/heartbeat?token={token_x}")
                self.assertEqual(ok_hb.status_code, 200)


if __name__ == "__main__":
    unittest.main()
