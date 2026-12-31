import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import random
import re
import socket
import subprocess
import threading
import time
from datetime import datetime

import psutil

ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
BLOCK = 128 * 1024
COLLECTORS = {"Parallel": "UseParallelGC", "G1": "UseG1GC", "ZGC": "UseZGC"}


def connect(port):
    return socket.create_connection(("127.0.0.1", port), timeout=10)


def line(stream):
    response = stream.readline()
    if not response.endswith(b"\n"):
        raise RuntimeError(f"Incomplete response: {response!r}")
    return response.rstrip(b"\n").decode("utf-8")


def command(port, text):
    with connect(port) as sock, sock.makefile("rb") as stream:
        sock.sendall(text.encode() + b"\n")
        return line(stream)


def upload(port, body):
    with connect(port) as sock, sock.makefile("rb") as stream:
        sock.sendall(f"UPLOAD {len(body)} benchmark.bin\n".encode())
        assert line(stream) == "READY"
        sock.sendall(body)
        response = line(stream)
        assert response.startswith("OK id="), response
        return response.split()[1].removeprefix("id=")


def download(port, file_id, size, expected_hash):
    with connect(port) as sock, sock.makefile("rb") as stream:
        sock.sendall(f"DOWNLOAD {file_id}\n".encode())
        assert line(stream) == f"FILE {size} {expected_hash}"
        digest = hashlib.sha256()
        left = size
        while left:
            chunk = stream.read(min(left, BLOCK))
            if not chunk:
                raise RuntimeError("Incomplete download")
            digest.update(chunk)
            left -= len(chunk)
        assert digest.hexdigest() == expected_hash


def query_metadata(port, file_id):
    with connect(port) as sock, sock.makefile("rb") as stream:
        for index in range(32):
            request = f"INFO {file_id}\n" if index % 2 == 0 else "LIST 0 4\n"
            sock.sendall(request.encode())
            assert line(stream).startswith("OK ")


def do_round(pool, port, body, expected_hash):
    started = time.perf_counter()
    ids = list(pool.map(lambda _: upload(port, body), range(4)))
    transfers = [pool.submit(download, port, file_id, len(body), expected_hash) for file_id in ids * 2]
    queries = [pool.submit(query_metadata, port, file_id) for file_id in ids]
    for future in transfers + queries:
        future.result()
    for file_id in ids:
        assert command(port, f"DELETE {file_id}") == "OK deleted=true"
    return time.perf_counter() - started


def dump_threads(jcmd, proc, port, body, folder):
    file_id = upload(port, body)
    with connect(port) as receiving, receiving.makefile("rb") as upload_reply, \
            connect(port) as sending, sending.makefile("rb") as download_reply:
        receiving.sendall(b"UPLOAD 100 waiting.bin\n")
        assert line(upload_reply) == "READY"
        receiving.sendall(b"partial body")
        sending.sendall(f"DOWNLOAD {file_id}\n".encode())
        assert line(download_reply).startswith("FILE ")
        with (folder / "threads-platform.txt").open("w", encoding="utf-8") as output:
            subprocess.run([jcmd, str(proc.pid), "Thread.print", "-l"], stdout=output, check=True, timeout=8)
        subprocess.run([jcmd, str(proc.pid), "Thread.dump_to_file", "-format=json",
                        str(folder / "threads.json")], check=True, timeout=8)
    command(port, f"DELETE {file_id}")


def process_cpu(process):
    times = process.cpu_times()
    return times.user + times.system


def get_pauses(path, start, end):
    pauses = []
    for record in path.read_text(encoding="utf-8").splitlines():
        match = re.match(r"\[([^]]+)\].*\[gc(?:,phases)?\s*\]\s+GC\(\d+\).*?\bPause\b.*?([\d.]+)ms$", record)
        if match and start <= datetime.fromisoformat(match[1]).timestamp() <= end:
            pauses.append(float(match[2]))
    return pauses


def run_collector(args, folder, name, body, expected_hash, cpus):
    folder.mkdir()
    env = dict(os.environ, TEXTLAB_BIND="127.0.0.1", TEXTLAB_STORAGE=str(folder / "storage"),
               TEXTLAB_QUOTA_BYTES=str(max(8 * len(body), MIB)))
    classpath = str(ROOT / "build" / "install" / "javapro-bighw" / "lib" / "*")
    java = [
        args.java, "-Xms512m", "-Xmx512m", f"-XX:ActiveProcessorCount={len(cpus)}",
        f"-XX:+{COLLECTORS[name]}", "-Xlog:gc*=info:file=gc.log:utctime,uptime,level,tags",
        "-XX:+UnlockDiagnosticVMOptions", "-XX:+LogCompilation", "-XX:LogFile=jit.xml",
        "-cp", classpath, str(ROOT / "tools" / "BenchmarkServer.java"),
    ]
    with (folder / "server.stderr.txt").open("w", encoding="utf-8") as errors:
        with subprocess.Popen(java, cwd=folder, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=errors, text=True) as proc:
            try:
                process = psutil.Process(proc.pid)
                process.cpu_affinity(cpus)
                ready = proc.stdout.readline()
                if not ready.startswith("PORT "):
                    raise RuntimeError(f"Server failed to start, see {errors.name}: {ready}")
                port = int(ready.split()[1])
                dump_threads(args.jcmd, proc, port, body, folder)
                with concurrent.futures.ThreadPoolExecutor(12) as pool:
                    warmup = [do_round(pool, port, body, expected_hash) for _ in range(args.warmup)]
                    peak_rss = [process.memory_info().rss]
                    finish_sample = threading.Event()

                    def sample_rss():
                        while not finish_sample.wait(0.05):
                            peak_rss[0] = max(peak_rss[0], process.memory_info().rss)

                    sampler = threading.Thread(target=sample_rss)
                    sampler.start()
                    started_utc = time.time()
                    started = time.perf_counter()
                    cpu_start = process_cpu(process)
                    try:
                        rounds = [do_round(pool, port, body, expected_hash) for _ in range(args.rounds)]
                    finally:
                        stopped_utc = time.time()
                        cpu = process_cpu(process) - cpu_start
                        elapsed = time.perf_counter() - started
                        finish_sample.set()
                        sampler.join()
            finally:
                if proc.poll() is None:
                    proc.stdin.write("\n")
                    proc.stdin.flush()
                    try:
                        proc.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
            if proc.returncode:
                raise RuntimeError(f"Server exited with {proc.returncode}, see {errors.name}")

    pauses = get_pauses(folder / "gc.log", started_utc, stopped_utc)
    return {
        "mib_per_second": round((12 * len(body) * args.rounds / MIB) / elapsed, 2),
        "seconds": round(elapsed, 3),
        "cpu_seconds": round(cpu, 3),
        "cpu_percent_of_one_core": round(100 * cpu / elapsed, 2),
        "sampled_peak_rss_mib": round(peak_rss[0] / MIB, 2),
        "pause_count": len(pauses),
        "pause_total_ms": round(sum(pauses), 3),
        "pause_max_ms": max(pauses, default=0.0),
        "warmup_seconds_per_round": [round(x, 3) for x in warmup],
        "seconds_per_round": [round(x, 3) for x in rounds],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", default="java")
    parser.add_argument("--jcmd", default="jcmd")
    parser.add_argument("--mib", type=int, default=16)
    parser.add_argument("--rounds", type=int, default=15)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--cpus", type=int, default=4)
    parser.add_argument("--output", type=Path, default=ROOT / "build" / "jvm-study")
    args = parser.parse_args()
    args.java = str(Path(args.java).resolve()) if Path(args.java).is_file() else args.java
    args.jcmd = str(Path(args.jcmd).resolve()) if Path(args.jcmd).is_file() else args.jcmd
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    cpus = psutil.Process().cpu_affinity()[:args.cpus]
    if not cpus or not 1 <= args.mib <= 1024 or args.rounds < 1 or args.warmup < 0:
        parser.error("Use positive limits and rounds, file size up to 1024 MiB")
    jdk = subprocess.run([args.java, "-version"], capture_output=True, text=True, check=True).stderr.strip()
    body = random.Random(64).randbytes(args.mib * MIB)
    expected_hash = hashlib.sha256(body).hexdigest()
    result = {"jdk": jdk, "cpus": cpus, "file_mib": args.mib, "rounds": args.rounds,
              "warmup_rounds": args.warmup, "collectors": {}}
    for name in COLLECTORS:
        result["collectors"][name] = run_collector(args, output / name, name, body, expected_hash, cpus)
        (output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(name, json.dumps(result["collectors"][name]), flush=True)


if __name__ == "__main__":
    main()
