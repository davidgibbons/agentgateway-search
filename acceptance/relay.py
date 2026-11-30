"""Loopback test ingress for two internal-only Docker networks."""
import asyncio


async def forward(reader, writer):
    port = writer.get_extra_info("sockname")[1]
    dest = "full" if port == 3000 else "candidate"
    try:
        upstream, outbound = await asyncio.open_connection(dest, port)
    except OSError:
        writer.close()
        return

    async def pump(source, sink):
        while data := await source.read(65536):
            sink.write(data)
            await sink.drain()
        sink.write_eof()

    try:
        await asyncio.gather(pump(reader, outbound), pump(upstream, writer))
    finally:
        writer.close()
        outbound.close()


async def main():
    servers = [await asyncio.start_server(forward, "0.0.0.0", port) for port in (8080, 3000)]
    await asyncio.gather(*(s.serve_forever() for s in servers))


asyncio.run(main())
