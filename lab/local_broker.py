"""One ephemeral, loopback-only KRaft broker for a laptop without Docker."""
import os
import socket
import subprocess
import time
import uuid
from contextlib import contextmanager
from pathlib import Path


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def kafka(root):
    tools = Path(os.environ["KAFKA_HOME"]).resolve() / "bin"
    broker = free_port()
    controller = free_port()
    while controller == broker:
        controller = free_port()
    config = root / "server.properties"
    config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{broker},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{broker}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={root / 'kraft'}
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
""")
    env = dict(os.environ, KAFKA_HEAP_OPTS="-Xms256m -Xmx512m", LOG_DIR=str(root / "kafka-logs"))
    with (root / "broker.log").open("w") as log:
        subprocess.run([tools / "kafka-storage.sh", "format", "-t", uuid.uuid4().hex[:22],
                        "-c", config], env=env, check=True, stdout=log, stderr=subprocess.STDOUT)
        process = subprocess.Popen([tools / "kafka-server-start.sh", config], env=env,
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    socket.create_connection(("127.0.0.1", broker), timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.25)
            else:
                raise RuntimeError(f"Kafka did not start. See {log.name}")
            yield f"127.0.0.1:{broker}"
        finally:
            process.terminate()
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
