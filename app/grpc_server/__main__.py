"""``python -m app.grpc_server``: serve gRPC until SIGTERM or SIGINT, then shut down cleanly."""

import asyncio
import signal

from app.grpc_server.server import serve


async def _serve_until_signalled() -> None:
  stop_requested = asyncio.Event()
  loop = asyncio.get_running_loop()
  # A signal only sets the event, so a second one cannot interrupt the shutdown.
  for signum in (signal.SIGTERM, signal.SIGINT):
    loop.add_signal_handler(signum, stop_requested.set)

  serving = asyncio.create_task(serve())
  stopping = asyncio.create_task(stop_requested.wait())
  await asyncio.wait({serving, stopping}, return_when=asyncio.FIRST_COMPLETED)
  stopping.cancel()
  serving.cancel()
  await asyncio.wait({serving})
  if not serving.cancelled():
    serving.result()  # A server that failed to start or stop must exit non-zero.


if __name__ == "__main__":
  asyncio.run(_serve_until_signalled())
