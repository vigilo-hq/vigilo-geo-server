import asyncio

from config import REAPER_INTERVAL_SECONDS, STREAM_IDLE_TIMEOUT_SECONDS
from connection_manager import EdgeConnectionManager
from geo_store import GeoRegistryStore


async def idle_stream_reaper_loop(
    store: GeoRegistryStore,
    conn_manager: EdgeConnectionManager,
    stop_event: asyncio.Event,
    idle_timeout_seconds: float = STREAM_IDLE_TIMEOUT_SECONDS,
    interval_seconds: float = REAPER_INTERVAL_SECONDS,
):
    """
    Background reaper task that monitors passenger heartbeats per camera and emits
    `stop_stream` to the owning Edge Server when a stream has been idle past `idle_timeout_seconds`.
    """
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
            break
        except asyncio.TimeoutError:
            pass

        try:
            expired = await store.get_idle_streams(idle_timeout_seconds)
            for rec in expired:
                print(
                    f"[IdleStreamReaper] Camera {rec.cam_id} on {rec.edge_node_id} idle "
                    f"> {idle_timeout_seconds:.0f}s; sending stop_stream"
                )
                await conn_manager.send_command(rec.edge_node_id, "stop_stream", rec.cam_id)
                await store.clear_stream_requested(rec.edge_node_id, rec.cam_id)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            print(f"[IdleStreamReaper] Error during sweep: {exc}")
