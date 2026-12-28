#!/usr/bin/env python3
"""Continuous cancel & disconnect stress harness for ioq EchoServer (M2).

Exercises:
  1. Partial frames + abrupt close(SO_LINGER=0) -> TCP RST mid-recv/mid-send.
  2. Stalled readers -> server send backpressure + send_timeout cancels.
  3. Concurrent burst traffic -> ENOBUFS on ProvidedBufRing + re-arming.
  4. Patterned echo connections -> end-to-end byte-for-byte integrity.
  5. Periodic quiesce checks -> /proc/<pid>/fd count == baseline + 0 server aborts.
"""

import argparse
import asyncio
import os
import random
import signal
import socket
import struct
import subprocess
import sys
import time
from dataclasses import dataclass


@dataclass
class Stats:
    rst_conns: int = 0
    stall_conns: int = 0
    burst_conns: int = 0
    echo_conns: int = 0
    echo_bytes_verified: int = 0
    quiesce_checks: int = 0
    max_observed_fds: int = 0
    errors: int = 0


def set_linger_rst(sock: socket.socket) -> None:
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))


def count_proc_fds(pid: int) -> int:
    return len(os.listdir(f"/proc/{pid}/fd"))


def make_pattern(seed: int, length: int) -> bytes:
    # Fast deterministic pattern
    base = bytes(((seed * 31 + i * 17) & 0xFF) for i in range(min(length, 256)))
    if length <= 256:
        return base[:length]
    reps, rem = divmod(length, 256)
    return base * reps + base[:rem]


async def connect_nonblock(loop: asyncio.AbstractEventLoop, host: str, port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        await asyncio.wait_for(loop.sock_connect(sock, (host, port)), timeout=5.0)
        return sock
    except Exception:
        sock.close()
        raise


async def run_partial_rst(
    loop: asyncio.AbstractEventLoop,
    host: str,
    port: int,
    rng: random.Random,
    stats: Stats,
) -> None:
    sock = None
    try:
        sock = await connect_nonblock(loop, host, port)
        set_linger_rst(sock)
        if rng.random() < 0.5:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        size = rng.choice([1, 7, 64, 512, 4096, 16384, 32768])
        payload = make_pattern(rng.randint(1, 10000), size)
        split = rng.randint(1, len(payload))
        await asyncio.wait_for(loop.sock_sendall(sock, payload[:split]), timeout=3.0)
        if rng.random() < 0.4:
            try:
                await asyncio.wait_for(loop.sock_recv(sock, 256), timeout=0.02)
            except asyncio.TimeoutError:
                pass
        if rng.random() < 0.3 and split < len(payload):
            try:
                await asyncio.wait_for(loop.sock_sendall(sock, payload[split:]), timeout=1.0)
            except (OSError, asyncio.TimeoutError):
                pass
        stats.rst_conns += 1
    except (OSError, asyncio.TimeoutError):
        stats.rst_conns += 1
    finally:
        if sock is not None:
            sock.close()


async def run_stall_timeout(
    loop: asyncio.AbstractEventLoop,
    host: str,
    port: int,
    rng: random.Random,
    stats: Stats,
    send_timeout_ms: int,
) -> None:
    sock = None
    try:
        sock = await connect_nonblock(loop, host, port)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        # Keep sending 256 KB chunks until the TCP window + server SO_SNDBUF
        # genuinely fill up (sock_sendall times out), forcing server SEND backpressure.
        chunk = make_pattern(rng.randint(1, 10000), 262144)
        for _ in range(32):  # up to 8 MB
            try:
                await asyncio.wait_for(loop.sock_sendall(sock, chunk), timeout=0.25)
            except (OSError, asyncio.TimeoutError):
                break

        # Stall reads past server's send_timeout_ms so server cancels SEND + RECV and closes.
        wait_s = (send_timeout_ms / 1000.0) + 0.8
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            await asyncio.sleep(0.1)
            if time.monotonic() >= deadline - 0.3:
                try:
                    data = await asyncio.wait_for(loop.sock_recv(sock, 1024), timeout=0.05)
                    if not data:
                        break
                except (OSError, asyncio.TimeoutError):
                    break
        stats.stall_conns += 1
    except (OSError, asyncio.TimeoutError):
        stats.stall_conns += 1
    finally:
        if sock is not None:
            sock.close()


async def run_echo_verify(
    loop: asyncio.AbstractEventLoop,
    host: str,
    port: int,
    rng: random.Random,
    stats: Stats,
    small_rcvbuf: bool = False,
    burst_delay: float = 0.0,
) -> None:
    sock = None
    try:
        sock = await connect_nonblock(loop, host, port)
        if small_rcvbuf:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        size = rng.choice([1, 32, 256, 1024, 4096, 16384, 32768])
        seed = rng.randint(1, 1_000_000)
        payload = make_pattern(seed, size)

        async def sender() -> None:
            await loop.sock_sendall(sock, payload)
            sock.shutdown(socket.SHUT_WR)

        async def receiver() -> bytes:
            if burst_delay > 0:
                await asyncio.sleep(burst_delay)
            chunks = []
            got = 0
            while got < size:
                data = await loop.sock_recv(sock, 8192)
                if not data:
                    break
                chunks.append(data)
                got += len(data)
            return b"".join(chunks)

        _, echoed = await asyncio.wait_for(
            asyncio.gather(sender(), receiver()),
            timeout=15.0,
        )
        if echoed != payload:
            raise AssertionError(
                f"Echo mismatch! seed={seed} expected={len(payload)} got={len(echoed)}"
            )
        if small_rcvbuf:
            stats.burst_conns += 1
        else:
            stats.echo_conns += 1
        stats.echo_bytes_verified += len(echoed)
    finally:
        if sock is not None:
            sock.close()


async def run_burst_wave(
    loop: asyncio.AbstractEventLoop,
    host: str,
    port: int,
    rng: random.Random,
    stats: Stats,
    wave_size: int = 24,
) -> None:
    tasks = [
        run_echo_verify(
            loop,
            host,
            port,
            random.Random(rng.randint(1, 1_000_000)),
            stats,
            small_rcvbuf=True,
            burst_delay=0.05,
        )
        for _ in range(wave_size)
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for res in results:
        if isinstance(res, AssertionError):
            raise res
        if isinstance(res, Exception):
            stats.errors += 1


def parse_ready_line(line: str) -> tuple[int, int]:
    parts = {}
    for tok in line.strip().split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            parts[k] = v
    return int(parts["port"]), int(parts["baseline_fds"])


async def stress_loop(args: argparse.Namespace) -> int:
    server_cmd = [
        args.server_bin,
        "--port",
        str(args.port),
        "--num-leases",
        str(args.num_leases),
        "--lease-size",
        str(args.lease_size),
        "--num-recv-chunks",
        str(args.num_recv_chunks),
        "--recv-chunk-size",
        str(args.recv_chunk_size),
        "--op-capacity",
        str(args.op_capacity),
        "--sq-entries",
        str(args.sq_entries),
        "--send-timeout-ms",
        str(args.send_timeout_ms),
    ]
    if args.no_debug:
        server_cmd.append("--no-debug")

    proc = subprocess.Popen(
        server_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )

    try:
        assert proc.stdout is not None
        ready_line = proc.stdout.readline()
        if not ready_line.startswith("READY "):
            stderr_out = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(
                f"Server failed to start: stdout={ready_line!r} stderr={stderr_out!r}"
            )
        port, baseline_fds = parse_ready_line(ready_line)
        print(
            f"[stress_m2] server pid={proc.pid} port={port} baseline_fds={baseline_fds} "
            f"duration={args.duration}s quiesce_interval={args.quiesce_interval}s",
            flush=True,
        )

        loop = asyncio.get_running_loop()
        stats = Stats(max_observed_fds=baseline_fds)
        start_time = time.monotonic()
        end_time = start_time + args.duration
        next_quiesce = start_time + args.quiesce_interval
        next_log = start_time + min(10.0, args.quiesce_interval)

        pause_event = asyncio.Event()
        pause_event.set()
        stop_flag = False
        fatal_error: list[BaseException] = []

        async def worker(worker_id: int) -> None:
            rng = random.Random(args.seed + worker_id * 1009)
            while not stop_flag and time.monotonic() < end_time:
                await pause_event.wait()
                if stop_flag or time.monotonic() >= end_time:
                    break
                if proc.poll() is not None:
                    fatal_error.append(
                        RuntimeError(f"Server exited unexpectedly with rc={proc.returncode}")
                    )
                    return

                roll = rng.random()
                try:
                    if roll < 0.35:
                        await run_partial_rst(loop, "127.0.0.1", port, rng, stats)
                    elif roll < 0.55:
                        await run_stall_timeout(
                            loop, "127.0.0.1", port, rng, stats, args.send_timeout_ms
                        )
                    elif roll < 0.70 and worker_id == 0:
                        await run_burst_wave(loop, "127.0.0.1", port, rng, stats, wave_size=24)
                    else:
                        await run_echo_verify(loop, "127.0.0.1", port, rng, stats)
                except AssertionError as exc:
                    fatal_error.append(exc)
                    return
                except Exception:
                    stats.errors += 1

        async def monitor_and_quiesce() -> None:
            nonlocal next_quiesce, next_log, stop_flag
            while not stop_flag and time.monotonic() < end_time:
                await asyncio.sleep(0.5)
                if fatal_error:
                    stop_flag = True
                    pause_event.set()
                    return
                if proc.poll() is not None:
                    fatal_error.append(
                        RuntimeError(f"Server exited unexpectedly with rc={proc.returncode}")
                    )
                    stop_flag = True
                    pause_event.set()
                    return

                cur_fds = count_proc_fds(proc.pid)
                if cur_fds > stats.max_observed_fds:
                    stats.max_observed_fds = cur_fds

                now = time.monotonic()
                if now >= next_log:
                    elapsed = now - start_time
                    print(
                        f"[stress_m2] t={elapsed:.1f}s fds={cur_fds}/{baseline_fds} "
                        f"max_fds={stats.max_observed_fds} rst={stats.rst_conns} "
                        f"stall={stats.stall_conns} burst={stats.burst_conns} "
                        f"echo={stats.echo_conns} bytes={stats.echo_bytes_verified} "
                        f"errs={stats.errors}",
                        flush=True,
                    )
                    next_log = now + min(30.0, max(5.0, args.quiesce_interval))

                if now >= next_quiesce and now + 5.0 < end_time:
                    # Pause new work? We instead do a full worker drain by temporarily
                    # stopping workers? Better: wait for active connections to settle is
                    # cleanest if we just check FD bound during active load, and do a real
                    # quiesce barrier by cancelling/restarting worker pool or using a barrier.
                    next_quiesce = now + args.quiesce_interval

        # Run in quiesce epochs so every epoch drains 100% of client sockets
        # and verifies /proc/<pid>/fd returns to exact baseline_fds!
        while time.monotonic() < end_time and not fatal_error:
            epoch_end = min(end_time, time.monotonic() + args.quiesce_interval)
            stop_flag = False

            async def epoch_worker(worker_id: int, deadline: float) -> None:
                rng = random.Random(args.seed + worker_id * 1009 + stats.quiesce_checks * 7919)
                while not stop_flag and time.monotonic() < deadline:
                    if proc.poll() is not None:
                        fatal_error.append(
                            RuntimeError(f"Server exited unexpectedly with rc={proc.returncode}")
                        )
                        return
                    roll = rng.random()
                    try:
                        if roll < 0.35:
                            await run_partial_rst(loop, "127.0.0.1", port, rng, stats)
                        elif roll < 0.55:
                            await run_stall_timeout(
                                loop, "127.0.0.1", port, rng, stats, args.send_timeout_ms
                            )
                        elif roll < 0.70 and worker_id == 0:
                            await run_burst_wave(
                                loop, "127.0.0.1", port, rng, stats, wave_size=36
                            )
                        else:
                            await run_echo_verify(loop, "127.0.0.1", port, rng, stats)
                    except AssertionError as exc:
                        fatal_error.append(exc)
                        return
                    except Exception:
                        stats.errors += 1

            async def epoch_watchdog(deadline: float) -> None:
                nonlocal next_log
                while time.monotonic() < deadline and not fatal_error:
                    await asyncio.sleep(0.5)
                    if proc.poll() is not None:
                        fatal_error.append(
                            RuntimeError(f"Server exited unexpectedly with rc={proc.returncode}")
                        )
                        return
                    cur_fds = count_proc_fds(proc.pid)
                    if cur_fds > stats.max_observed_fds:
                        stats.max_observed_fds = cur_fds
                    now = time.monotonic()
                    if now >= next_log:
                        elapsed = now - start_time
                        print(
                            f"[stress_m2] t={elapsed:.1f}s fds={cur_fds}/{baseline_fds} "
                            f"max_fds={stats.max_observed_fds} rst={stats.rst_conns} "
                            f"stall={stats.stall_conns} burst={stats.burst_conns} "
                            f"echo={stats.echo_conns} bytes={stats.echo_bytes_verified} "
                            f"errs={stats.errors}",
                            flush=True,
                        )
                        next_log = now + min(30.0, max(5.0, args.quiesce_interval))

            workers = [epoch_worker(i, epoch_end) for i in range(args.concurrency)]
            await asyncio.gather(epoch_watchdog(epoch_end), *workers)
            if fatal_error:
                raise fatal_error[0]

            # Quiesce check: all client sockets in this epoch are closed.
            # Wait briefly for server io_uring CLOSE CQEs to complete and check /proc/<pid>/fd.
            q_deadline = time.monotonic() + 5.0
            cur_fds = count_proc_fds(proc.pid)
            while cur_fds != baseline_fds and time.monotonic() < q_deadline:
                await asyncio.sleep(0.05)
                cur_fds = count_proc_fds(proc.pid)
            if cur_fds != baseline_fds:
                raise AssertionError(
                    f"FD leak detected at quiesce! /proc/{proc.pid}/fd has {cur_fds} "
                    f"(expected baseline {baseline_fds})"
                )
            stats.quiesce_checks += 1
            print(
                f"[stress_m2] quiesce #{stats.quiesce_checks} OK: "
                f"/proc/{proc.pid}/fd={cur_fds} == baseline={baseline_fds}",
                flush=True,
            )

        # Clean shutdown via SIGINT
        proc.send_signal(signal.SIGINT)
        stdout_rest, stderr_rest = proc.communicate(timeout=10)
        if proc.returncode != 0:
            raise RuntimeError(
                f"Server failed on SIGINT shutdown: rc={proc.returncode}\n"
                f"stdout={stdout_rest}\nstderr={stderr_rest}"
            )
        print(f"[stress_m2] server output: {stdout_rest.strip()}", flush=True)
        if "SHUTDOWN clean=True" not in stdout_rest:
            raise AssertionError(f"Expected clean=True shutdown, got: {stdout_rest!r}")
        print(
            f"[PASS] stress_m2 completed: quiesce_checks={stats.quiesce_checks} "
            f"rst={stats.rst_conns} stall={stats.stall_conns} burst={stats.burst_conns} "
            f"echo={stats.echo_conns} bytes={stats.echo_bytes_verified} "
            f"max_fds={stats.max_observed_fds} client_errs={stats.errors}",
            flush=True,
        )
        return 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def main() -> int:
    parser = argparse.ArgumentParser(description="M2 Cancel & Disconnect Stress Harness")
    parser.add_argument("--server-bin", default="build/stress_server")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--duration", type=float, default=30.0, help="Total soak duration in seconds")
    parser.add_argument("--quiesce-interval", type=float, default=15.0, help="Seconds between quiesce FD checks")
    parser.add_argument("--concurrency", type=int, default=16, help="Concurrent stress workers")
    parser.add_argument("--num-leases", type=int, default=16)
    parser.add_argument("--lease-size", type=int, default=4096)
    parser.add_argument("--num-recv-chunks", type=int, default=16)
    parser.add_argument("--recv-chunk-size", type=int, default=4096)
    parser.add_argument("--op-capacity", type=int, default=512)
    parser.add_argument("--sq-entries", type=int, default=512)
    parser.add_argument("--send-timeout-ms", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-debug", action="store_true")
    args = parser.parse_args()

    return asyncio.run(stress_loop(args))


if __name__ == "__main__":
    sys.exit(main())
