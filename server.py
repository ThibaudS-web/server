"""
CamStream — Serveur relais WebSocket
Reçoit le flux JPEG depuis le téléphone et le redistribue aux viewers (PC).
"""

import asyncio
import websockets
import logging
import os
import json
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("camstream")

# Clients connectés
streamers: set = set()   # téléphones qui envoient la caméra
viewers:   set = set()   # PC qui regardent

# Stats
stats = {
    "frames_relayed": 0,
    "bytes_relayed": 0,
    "started_at": datetime.now().isoformat()
}


async def handle_connection(websocket):
    """
    Protocole :
      - Le client envoie d'abord un message texte : "streamer" ou "viewer"
      - Ensuite le streamer envoie des frames JPEG binaires en boucle
      - Le serveur redistribue chaque frame à tous les viewers connectés
    """
    remote = websocket.remote_address
    role = None

    try:
        # 1. Identification du rôle
        role_msg = await asyncio.wait_for(websocket.recv(), timeout=10)
        if not isinstance(role_msg, str):
            await websocket.close(1003, "Expected text role message")
            return

        role = role_msg.strip().lower()
        if role not in ("streamer", "viewer"):
            await websocket.close(1003, f"Unknown role: {role}")
            return

        if role == "streamer":
            streamers.add(websocket)
            log.info(f"📱 Streamer connecté depuis {remote}  (total: {len(streamers)})")
            await websocket.send(json.dumps({"status": "ok", "role": "streamer"}))

            # Recevoir les frames et les relayer
            async for frame in websocket:
                if not isinstance(frame, bytes):
                    continue
                stats["frames_relayed"] += 1
                stats["bytes_relayed"] += len(frame)

                if viewers:
                    await asyncio.gather(
                        *[v.send(frame) for v in viewers],
                        return_exceptions=True
                    )

        elif role == "viewer":
            viewers.add(websocket)
            log.info(f"💻 Viewer connecté depuis {remote}  (total: {len(viewers)})")
            await websocket.send(json.dumps({"status": "ok", "role": "viewer"}))

            # Attendre passivement (les frames arrivent du streamer)
            await websocket.wait_closed()

    except asyncio.TimeoutError:
        log.warning(f"Timeout d'identification depuis {remote}")
    except websockets.exceptions.ConnectionClosedOK:
        pass
    except websockets.exceptions.ConnectionClosedError as e:
        log.warning(f"Connexion fermée brusquement ({remote}): {e}")
    except Exception as e:
        log.error(f"Erreur inattendue ({remote}): {e}")
    finally:
        if role == "streamer" and websocket in streamers:
            streamers.discard(websocket)
            log.info(f"📱 Streamer déconnecté  (restants: {len(streamers)})")
            # Notifier les viewers
            if viewers:
                msg = json.dumps({"status": "streamer_disconnected"})
                await asyncio.gather(*[v.send(msg) for v in viewers], return_exceptions=True)

        elif role == "viewer" and websocket in viewers:
            viewers.discard(websocket)
            log.info(f"💻 Viewer déconnecté  (restants: {len(viewers)})")


async def stats_loop():
    """Affiche les stats toutes les 30 secondes."""
    while True:
        await asyncio.sleep(30)
        log.info(
            f"📊 Stats — streamers: {len(streamers)}, viewers: {len(viewers)}, "
            f"frames: {stats['frames_relayed']}, "
            f"data: {stats['bytes_relayed'] / 1_000_000:.1f} MB"
        )


async def main():
    port = int(os.environ.get("PORT", 8765))
    host = "0.0.0.0"

    log.info(f"🚀 CamStream server démarré sur ws://{host}:{port}")
    log.info("   En attente de connexions (streamer + viewer)...")

    async with websockets.serve(
        handle_connection,
        host,
        port,
        max_size=5 * 1024 * 1024,   # 5 MB par frame max
        ping_interval=20,
        ping_timeout=30,
    ):
        await asyncio.gather(asyncio.Future(), stats_loop())


if __name__ == "__main__":
    asyncio.run(main())
