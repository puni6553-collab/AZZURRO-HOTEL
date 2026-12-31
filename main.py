"""Entry point: runs the hotel engine together with the FastAPI control server.

    python main.py            # engine + dashboard on http://127.0.0.1:8000
    python main.py --port 9000
    python main.py --headless # engine only, no dashboard
"""
from __future__ import annotations

import argparse
import asyncio
import sys

import uvicorn

from hotelbot import config
from hotelbot.api import HotelAPI
from hotelbot.engine import Engine
from hotelbot.server import create_app


async def _run_headless(engine: Engine) -> None:
    await engine.run()
    await engine.api.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Azzurro hotel autopilot")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--headless", action="store_true", help="run without the dashboard")
    args = parser.parse_args()

    if not config.HOTEL_API_KEY:
        print("HOTEL_API_KEY is missing - add it to .env", file=sys.stderr)
        return 2

    api = HotelAPI()
    engine = Engine(api)

    if args.headless:
        try:
            asyncio.run(_run_headless(engine))
        except KeyboardInterrupt:
            print("stopped")
        finally:
            print("bye")
        return 0

    app = create_app(engine)

    @app.on_event("startup")
    async def _start() -> None:          # pragma: no cover
        engine.start()
        print(f"dashboard -> http://{args.host}:{args.port}/")

        async def _watchdog() -> None:
            """Restart the engine if it ever dies while a day is still running."""
            while True:
                await asyncio.sleep(10)
                try:
                    if engine.state.finished or engine._stop.is_set():
                        return
                    task = engine._task
                    if task is not None and task.done():
                        err = task.exception()
                        engine.state.add_log(
                            "error", f"engine crashed ({err}) - restarting")
                        engine.start()
                except Exception:
                    pass

        asyncio.create_task(_watchdog())

    @app.on_event("shutdown")
    async def _stop() -> None:           # pragma: no cover
        await engine.stop()
        await engine.api.close()

    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
