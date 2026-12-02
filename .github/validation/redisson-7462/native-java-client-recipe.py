"""Real Redisson cache baseline on an isolated local Redis cluster."""
import binascii
import contextlib
import os
from pathlib import Path
import queue
import random
import socket
import subprocess
import threading
import time

class Redis:
    def __init__(self, port, readonly=False):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.infile = self.sock.makefile("rb")
        self.call("HELLO", "3")
        if readonly:
            assert self.call("READONLY") == "OK"

    def read(self):
        t = self.infile.read(1)
        if not t: raise EOFError()
        tail = self.infile.readline().removesuffix(b"\r\n")
        if t == b"+": return tail.decode()
        if t == b"-": raise RuntimeError(tail.decode())
        if t == b":": return int(tail)
        if t == b"_": return None
        if t == b"$":
            n = int(tail)
            if n < 0: return None
            v = self.infile.read(n+2)
            return v[:-2].decode()
        if t == b"%": return {self.read():self.read() for _ in range(int(tail))}
        if t == b"*": return [self.read() for _ in range(int(tail))]
        if t == b">": return ("push", [self.read() for _ in range(int(tail))])
        raise ValueError(t, tail)

    def call(self, *args):
        args = [str(v).encode() for v in args]
        payload = b"*%d\r\n" % len(args)
        for v in args:
            payload += b"$%d\r\n" % len(v) + v + b"\r\n"
        self.sock.sendall(payload)
        return self.read()

    def __enter__(self): return self
    def __exit__(self, *_):
        self.infile.close()
        self.sock.close()

def reserve():
    for _ in range(40):
        base = random.randrange(21200, 27000)
        try:
            with contextlib.ExitStack() as held:
                for offset in (0, 10000):
                    for i in range(7):
                        s = socket.socket()
                        held.enter_context(s)
                        s.bind(("127.0.0.1",base+offset+i))
            return list(range(base,base+7))
        except OSError: pass
    raise RuntimeError("no private local cluster ports")

P=Path(os.environ["STATE"])
exe=Path(os.environ["REDISBIN"])
java=Path(os.environ["JAVABIN"])
jar=Path(os.environ["REDISSON_JAR"])
class_dir=Path(os.environ["JAVA_CLASSES"])
ports=reserve()
standalone, ports=ports[-1],ports[:-1]
processes=[]
logs=[]
def wait_for_ping(endpoints):
    deadline = time.monotonic() + 10
    for port in endpoints:
        while True:
            try:
                with Redis(port) as connection:
                    assert connection.call("PING") == "PONG"
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(.1)

def sweep(mode, endpoints, pairs):
    addresses=[f"redis://127.0.0.1:{port}" for port in endpoints]
    err=(P/f"{mode}-client.stderr.log").open("w")
    cmd=[str(java/"java"),"-cp",os.pathsep.join((str(jar),str(class_dir))),"CacheClient",mode,*addresses]
    p=subprocess.Popen(cmd,text=True,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=err)
    messages=queue.Queue()
    def forward():
        for line in p.stdout:
            messages.put(line.strip())
        messages.put(None)
    threading.Thread(target=forward,daemon=True).start()
    def receive():
        while True:
            line=messages.get(timeout=20)
            if line is None: raise RuntimeError(f"Java {mode} failed early: {p.poll()}")
            if line.startswith("PROBE "): return line.split()
            print(mode,"client:",line,flush=True)
    stale=0
    try:
        assert receive()==["PROBE","ready"]
        for trial,(key,owner,replica) in enumerate(pairs):
            with Redis(owner) as writer:
                old=f"v{trial}-old"
                new=f"v{trial}-new"
                assert writer.call("SET",key,old)=="OK"
                if replica:
                    assert writer.call("WAIT","1","2000")>=1
                print("prime",key,old,file=p.stdin,flush=True)
                assert receive()==["PROBE","prime",old],(mode,key)
                assert writer.call("SET",key,new)=="OK"
                if replica:
                    assert writer.call("WAIT","1","2000")>=1
                    with Redis(replica,True) as read:
                        assert read.call("GET",key)==new,(mode,key)
                print("read",key,new,file=p.stdin,flush=True)
                read=receive()
                assert read[:3]==["PROBE","read",new],(mode,key,read)
                fresh=read[3]==new
                assert fresh or read[3]==old,(mode,key,read)
                stale+=not fresh
                print(mode,key,"uncached",read[2],"cached",read[3],"fresh" if fresh else "STALE",flush=True)
        print(mode,"stale",stale,"total",len(pairs),flush=True)
        return stale
    finally:
        p.stdin.close()
        try:
            p.wait(timeout=12)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)
        err.close()
        if p.returncode:
            raise RuntimeError(f"Java {mode} exited {p.returncode}")

try:
    for port in ports:
        d=P/str(port)
        d.mkdir(parents=True,exist_ok=False)
        log=(d/"server.log").open("wb")
        logs.append(log)
        processes.append(subprocess.Popen([str(exe/"redis-server"),"--port",str(port),
            "--bind","127.0.0.1","--cluster-enabled","yes", "--cluster-node-timeout","2500",
            "--save","","--appendonly","no","--dir",str(d),"--cluster-config-file","nodes.conf"],stdout=log,stderr=log))
    wait_for_ping(ports)
    creation=subprocess.run([str(exe/"redis-cli"),"--cluster","create",*[f"127.0.0.1:{p}" for p in ports],
        "--cluster-replicas","1","--cluster-yes"],capture_output=True,text=True,timeout=35)
    (P/"cluster-create.log").write_text(creation.stdout+creation.stderr)
    assert creation.returncode==0,creation.stdout+creation.stderr
    d=P/str(standalone)
    d.mkdir()
    log=(d/"server.log").open("wb")
    logs.append(log)
    processes.append(subprocess.Popen([str(exe/"redis-server"),"--port",str(standalone),
        "--bind","127.0.0.1","--save","","--appendonly","no","--dir",str(d)],stdout=log,stderr=log))
    wait_for_ping([standalone])

    # Explicitly cover each populated shard, not just the seed/master.
    until=time.monotonic()+10
    while time.monotonic()<until:
        with Redis(ports[0]) as root:
            shards=root.call("CLUSTER","SLOTS")
        if len(shards)==3 and all(len(shard)>=4 for shard in shards):
            break
        time.sleep(.2)
    assert len(shards)==3 and all(len(s)>=4 for s in shards),shards
    totals=[]
    for a,b,owner,replica,*other in shards:
        selected=[f"cache-{i}" for i in range(100) if a<=binascii.crc_hqx(f"cache-{i}".encode(),0)%16384<=b][:4]
        assert len(selected)==4,(a,b)
        totals.extend((f"redisson-7462:{{{tag}}}",owner[1],replica[1]) for tag in selected)

    assert sweep("standalone",[standalone],[(f"redisson-7462-{n}",standalone,None) for n in range(4)])==0
    failures={mode:sweep(mode,ports,totals) for mode in ("SLAVE","MASTER","MASTER_SLAVE")}
    print("SUMMARY",failures,flush=True)
    if os.environ.get("EXPECTATION") == "stock":
        assert failures["SLAVE"] > 0, "stock did not reproduce a stale SLAVE cache"
    else:
        assert not any(failures.values()), "cached reads still return stale values"

finally:
    for process in processes:
        if process.poll() is None:
            process.terminate()
    for process in processes:
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=5)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
    for file in logs: file.close()
