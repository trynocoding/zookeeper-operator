"""Forward the test ZooKeeper connection and drop one successful reconfig reply."""

import argparse
import asyncio
import contextlib
import datetime
import pathlib
import struct


async def read_frame(reader):
    prefix = await reader.readexactly(4)
    (length,) = struct.unpack(">I", prefix)
    if length > 16 * 1024 * 1024:
        raise ValueError(f"unexpected ZooKeeper frame size {length}")
    return prefix, await reader.readexactly(length)


async def run(upstream, address_file, evidence_file):
    upstream_ip, upstream_port = upstream.rsplit(":", 1)
    withheld = False

    def record(message):
        with evidence_file.open("a", encoding="utf-8") as file:
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            file.write(f"{now} {message}\n")

    async def handle(client_reader, client_writer):
        nonlocal withheld
        try:
            server_reader, server_writer = await asyncio.open_connection(upstream_ip, int(upstream_port))
        except OSError as error:
            record(f"upstream connection failed: {error}")
            client_writer.close()
            await client_writer.wait_closed()
            return
        requests = set()
        masked_zxid = None
        upstream_closed = False

        async def forward():
            nonlocal upstream_closed
            first = True
            while True:
                prefix, data = await read_frame(client_reader)
                # The initial connect request has a different header.
                if not first and len(data) >= 8:
                    xid, opcode = struct.unpack_from(">ii", data)
                    if opcode == 16:
                        requests.add(xid)
                        record(f"request xid={xid} expected_version={struct.unpack('>q', data[-8:])[0]:x}")
                first = False
                if not upstream_closed:
                    server_writer.write(prefix + data)
                    try:
                        await server_writer.drain()
                        continue
                    except ConnectionError:
                        if masked_zxid is None:
                            raise
                        upstream_closed = True
                # Preserve the heartbeat after a real commit reply has been
                # captured. This isolates the request deadline from session loss.
                if masked_zxid is not None and len(data) >= 8:
                    xid, opcode = struct.unpack_from(">ii", data)
                    if opcode == 11:
                        client_writer.write(struct.pack(">Iiqi", 16, xid, masked_zxid, 0))
                        await client_writer.drain()
                    elif opcode == -11:
                        return

        async def respond():
            nonlocal withheld, upstream_closed, masked_zxid
            first = True
            while True:
                try:
                    prefix, data = await read_frame(server_reader)
                except (asyncio.IncompleteReadError, ConnectionError):
                    if masked_zxid is None:
                        return
                    upstream_closed = True
                    record("upstream socket closed after committed reply; maintaining downstream heartbeat")
                    await asyncio.Future()
                    return
                if not first and len(data) >= 16:
                    xid, zxid, code = struct.unpack_from(">iqi", data)
                    if xid in requests:
                        requests.remove(xid)
                        if code == 0 and not withheld:
                            withheld = True
                            masked_zxid = zxid
                            record(f"withheld xid={xid} committed_zxid={zxid:x} code={code}")
                            continue
                        record(f"forwarded xid={xid} zxid={zxid:x} code={code}")
                first = False
                client_writer.write(prefix + data)
                await client_writer.drain()

        tasks = [asyncio.create_task(forward()), asyncio.create_task(respond())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for writer in (client_writer, server_writer):
                writer.close()
                with contextlib.suppress(ConnectionError):
                    await writer.wait_closed()

    async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
        listen_port = server.sockets[0].getsockname()[1]
        address_file.write_text(f"127.0.0.1:{listen_port}\n", encoding="utf-8")
        await server.serve_forever()


parser = argparse.ArgumentParser()
parser.add_argument("upstream")
parser.add_argument("address_file", type=pathlib.Path)
parser.add_argument("evidence_file", type=pathlib.Path)
args = parser.parse_args()
asyncio.run(run(args.upstream, args.address_file, args.evidence_file))
