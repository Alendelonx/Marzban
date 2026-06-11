import atexit
import re
import subprocess
import threading
from collections import deque
from contextlib import contextmanager

from app import logger
from app.xray.config import XRayConfig
from app.xray.config_manager import DEFAULT_INSTANCE
from config import DEBUG


class XRayProcess:
    """
    A single xray subprocess with its own stdout log buffer and restart lock.

    XRayCore manages one or more of these. A classic deployment has exactly one
    (named DEFAULT_INSTANCE); multi-core deployments run several, each fed a
    disjoint config slice on its own gRPC API port.
    """

    def __init__(self, name: str, executable_path: str, env: dict):
        self.name = name
        self.executable_path = executable_path
        self._env = env
        self.process = None
        self._restart_lock = threading.Lock()
        self._logs_buffer = deque(maxlen=100)
        self._temp_log_buffers = {}

    @property
    def started(self) -> bool:
        if not self.process:
            return False
        return self.process.poll() is None

    def __capture_process_logs(self, proc):
        # The process is captured by value so a quick restart can't make this
        # thread read a successor process's pipe.
        def capture():
            while proc.poll() is None:
                output = proc.stdout.readline()
                if output:
                    output = output.strip()
                    self._logs_buffer.append(output)
                    for buf in list(self._temp_log_buffers.values()):
                        buf.append(output)
                    if DEBUG:
                        logger.debug(output)

        threading.Thread(target=capture, daemon=True).start()

    @contextmanager
    def get_logs(self):
        buf = deque(self._logs_buffer, maxlen=100)
        buf_id = id(buf)
        try:
            self._temp_log_buffers[buf_id] = buf
            yield buf
        finally:
            del self._temp_log_buffers[buf_id]

    def start(self, config: XRayConfig):
        if self.started:
            raise RuntimeError("Xray is started already")

        if config.get('log', {}).get('logLevel') in ('none', 'error'):
            config['log']['logLevel'] = 'warning'

        cmd = [self.executable_path, "run", '-config', 'stdin:']
        self.process = subprocess.Popen(
            cmd,
            env=self._env,
            stdin=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdout=subprocess.PIPE,
            universal_newlines=True,
        )
        self.process.stdin.write(config.to_json())
        self.process.stdin.flush()
        self.process.stdin.close()

        self.__capture_process_logs(self.process)

    def stop(self):
        if not self.started:
            return

        proc = self.process
        self.process = None
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()

    def restart(self, config: XRayConfig):
        # Non-blocking guard: a restart already in flight just returns.
        if not self._restart_lock.acquire(blocking=False):
            return
        try:
            self.stop()
            self.start(config)
        finally:
            self._restart_lock.release()


class XRayCore:
    """
    Manager over one or more local xray processes.

    The facade methods (start/stop/restart/started/get_logs) operate on the
    DEFAULT_INSTANCE so all existing single-core call sites keep working
    unchanged. Multi-core orchestration uses the *_instance methods to run
    several processes side by side.
    """

    def __init__(self,
                 executable_path: str = "/usr/bin/xray",
                 assets_path: str = "/usr/share/xray"):
        self.executable_path = executable_path
        self.assets_path = assets_path

        self.version = self.get_version()
        self._env = {"XRAY_LOCATION_ASSET": assets_path}
        self._instances = {}  # name -> XRayProcess
        self._on_start_funcs = []
        self._on_stop_funcs = []

        atexit.register(lambda: self.stop())

    # ---- xray binary helpers ----
    def get_version(self):
        cmd = [self.executable_path, "version"]
        output = subprocess.check_output(cmd, stderr=subprocess.STDOUT).decode('utf-8')
        m = re.match(r'^Xray (\d+\.\d+\.\d+)', output)
        if m:
            return m.groups()[0]

    def get_x25519(self, private_key: str = None):
        cmd = [self.executable_path, "x25519"]
        if private_key:
            cmd.extend(['-i', private_key])
        output = subprocess.check_output(cmd, stderr=subprocess.STDOUT).decode('utf-8')
        m = re.match(r'Private key: (.+)\nPublic key: (.+)', output)
        if m:
            private, public = m.groups()
            return {
                "private_key": private,
                "public_key": public
            }

    # ---- per-instance management ----
    def _get_or_create(self, name: str) -> XRayProcess:
        proc = self._instances.get(name)
        if proc is None:
            proc = XRayProcess(name, self.executable_path, self._env)
            self._instances[name] = proc
        return proc

    def instances(self) -> list:
        return list(self._instances.keys())

    def start_instance(self, name: str, config: XRayConfig):
        proc = self._get_or_create(name)
        proc.start(config)
        logger.warning(f"Xray core {self.version} instance '{name}' started")
        if name == DEFAULT_INSTANCE:
            for func in self._on_start_funcs:
                threading.Thread(target=func).start()

    def stop_instance(self, name: str):
        proc = self._instances.get(name)
        if not proc:
            return
        was_started = proc.started
        proc.stop()
        logger.warning(f"Xray core instance '{name}' stopped")
        if was_started and name == DEFAULT_INSTANCE:
            for func in self._on_stop_funcs:
                threading.Thread(target=func).start()

    def restart_instance(self, name: str, config: XRayConfig):
        proc = self._get_or_create(name)
        proc.restart(config)

    def started_instance(self, name: str) -> bool:
        proc = self._instances.get(name)
        return bool(proc and proc.started)

    @contextmanager
    def get_instance_logs(self, name: str):
        proc = self._get_or_create(name)
        with proc.get_logs() as buf:
            yield buf

    # ---- backward-compatible facade over DEFAULT_INSTANCE ----
    @property
    def started(self) -> bool:
        return self.started_instance(DEFAULT_INSTANCE)

    def start(self, config: XRayConfig):
        self.start_instance(DEFAULT_INSTANCE, config)

    def stop(self):
        # Stop every instance (used at shutdown); fire on_stop hooks once.
        any_started = any(p.started for p in self._instances.values())
        for proc in list(self._instances.values()):
            proc.stop()
        if any_started:
            logger.warning("Xray core stopped")
            for func in self._on_stop_funcs:
                threading.Thread(target=func).start()

    def restart(self, config: XRayConfig):
        logger.warning("Restarting Xray core...")
        self.restart_instance(DEFAULT_INSTANCE, config)

    @contextmanager
    def get_logs(self):
        with self.get_instance_logs(DEFAULT_INSTANCE) as buf:
            yield buf

    def on_start(self, func: callable):
        self._on_start_funcs.append(func)
        return func

    def on_stop(self, func: callable):
        self._on_stop_funcs.append(func)
        return func
