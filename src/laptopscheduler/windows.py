"""Windows ownership, power/prerequisite probes, and Task Scheduler bridge."""

import ctypes
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
from ctypes import wintypes
from dataclasses import dataclass
from pathlib import Path

from .models import StartupStatus

MODULE_NAME = r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*"
ENDPOINT_TIMEOUT = 2
MODULE_PROBE = """
import sys
from importlib.machinery import PathFinder
from importlib.util import find_spec

module = sys.argv[1].split(".")
spec = find_spec(module[0])
for part in module[1:]:
    if spec is None or spec.submodule_search_locations is None:
        sys.exit(1)
    if spec.loader is not None and hasattr(spec.loader, "get_code"):
        spec.loader.get_code(spec.name)
    spec = PathFinder.find_spec(part, list(spec.submodule_search_locations))
if spec is not None and spec.submodule_search_locations is not None:
    if spec.loader is not None and hasattr(spec.loader, "get_code"):
        spec.loader.get_code(spec.name)
    spec = PathFinder.find_spec("__main__", list(spec.submodule_search_locations))
if spec is None or spec.loader is None or spec.loader.get_code(spec.name) is None:
    sys.exit(1)
"""


def require_windows():
    if sys.platform != "win32":
        raise OSError("LaptopScheduler 1.0 requires Windows")


class Ownership:
    """Kernel object existence owns app + database across sessions, without leases."""

    def __init__(self, app_id, path):
        require_windows()
        self.handles = []
        self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        self.kernel.CreateMutexW.argtypes = [
            ctypes.c_void_p,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        ]
        self.kernel.CreateMutexW.restype = wintypes.HANDLE
        self.kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        self.kernel.CloseHandle.restype = wintypes.BOOL
        try:
            for identity in (
                "app:" + app_id.casefold(),
                "db:" + os.path.normcase(str(path)),
            ):
                name = (
                    "Global\\LaptopScheduler-"
                    + hashlib.sha256(identity.encode()).hexdigest()
                )
                handle = self.kernel.CreateMutexW(None, False, name)
                error = ctypes.get_last_error()
                if not handle:
                    raise ctypes.WinError(error)
                self.handles.append(handle)
                if error == 183:  # ERROR_ALREADY_EXISTS
                    raise RuntimeError(
                        "Another scheduler owns this application or database"
                    )
        except BaseException:
            self.close()
            raise

    def close(self):
        for handle in self.handles:
            self.kernel.CloseHandle(handle)
        self.handles.clear()


class Windows:
    def __init__(self):
        require_windows()
        self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        self.kernel.SetThreadExecutionState.argtypes = [wintypes.DWORD]
        self.kernel.SetThreadExecutionState.restype = wintypes.DWORD
        self._network = None
        self._probing = False
        self._probe_lock = threading.Lock()
        self._endpoints = {}
        self._readiness = threading.local()
        self.wake = lambda: None

    @property
    def last_readiness(self):
        return getattr(self._readiness, "last", None)

    def awake(self):
        previous = self.kernel.SetThreadExecutionState(0x80000001)
        if not previous:
            raise ctypes.WinError(ctypes.get_last_error())
        return previous

    def restore(self, previous):
        if not self.kernel.SetThreadExecutionState(previous | 0x80000000):
            raise ctypes.WinError(ctypes.get_last_error())

    def power_status(self):
        class PowerStatus(ctypes.Structure):
            _fields_ = [
                ("ACLineStatus", ctypes.c_ubyte),
                ("BatteryFlag", ctypes.c_ubyte),
                ("BatteryLifePercent", ctypes.c_ubyte),
                ("SystemStatusFlag", ctypes.c_ubyte),
                ("BatteryLifeTime", wintypes.DWORD),
                ("BatteryFullLifeTime", wintypes.DWORD),
            ]

        status = PowerStatus()
        if not self.kernel.GetSystemPowerStatus(ctypes.byref(status)):
            return None
        return status

    def ac_ready(self):
        status = self.power_status()
        return (
            None
            if status is None or status.ACLineStatus == 255
            else status.ACLineStatus == 1
        )

    def idle_ready(self, seconds):
        class LastInput(ctypes.Structure):
            _fields_ = [("cbSize", wintypes.UINT), ("dwTime", wintypes.DWORD)]

        info = LastInput()
        info.cbSize = ctypes.sizeof(info)
        user = ctypes.WinDLL("user32", use_last_error=True)
        if not user.GetLastInputInfo(ctypes.byref(info)):
            return None
        self.kernel.GetTickCount.restype = wintypes.DWORD
        elapsed = (self.kernel.GetTickCount() - info.dwTime) & 0xFFFFFFFF
        return elapsed / 1000 >= seconds

    def _probe_network(self):
        try:
            ready = powershell({"operation": "network"})["ready"]
            reason = None if ready is True else "windows_internet_unavailable"
        except subprocess.TimeoutExpired:
            reason = "network_probe_timeout"
        except BaseException:
            reason = "network_probe_error"
        with self._probe_lock:
            self._network = Readiness.check(reason, freshness=5)
            self._probing = False
            self.wake()

    def _probe_endpoint(self, key, probe):
        try:
            reason = None if probe() is True else "endpoint_unavailable"
        except BaseException:
            reason = "endpoint_probe_error"
        with self._probe_lock:
            _, started, _ = self._endpoints[key]
            if time.monotonic() - started >= ENDPOINT_TIMEOUT:
                reason = "endpoint_probe_timeout"
            self._endpoints[key] = (
                probe,
                started,
                Readiness.check(reason, freshness=5),
            )
            self.wake()

    def probes_pending(self):
        with self._probe_lock:
            now = time.monotonic()
            return self._probing or any(
                result is None and now - started < ENDPOINT_TIMEOUT
                for _, started, result in self._endpoints.values()
            )

    def _endpoint(self, probe, start_probe):
        key = id(probe)
        now = time.monotonic()
        with self._probe_lock:
            # Hold the callable until eviction so a new probe cannot reuse its identity.
            self._endpoints = {
                k: v
                for k, v in self._endpoints.items()
                if v[2] is None or v[2].fresh_until > now
            }
            if key in self._endpoints:
                _, started, result = self._endpoints[key]
                if result is not None:
                    return result
                return Readiness.check(
                    "endpoint_probe_timeout"
                    if now - started >= ENDPOINT_TIMEOUT
                    else "endpoint_probe_pending"
                )
            if (
                start_probe
                and sum(result is None for _, _, result in self._endpoints.values()) < 4
            ):
                self._endpoints[key] = (probe, now, None)
                try:
                    threading.Thread(
                        target=self._probe_endpoint,
                        args=(key, probe),
                        name="LaptopScheduler-endpoint",
                        daemon=True,
                    ).start()
                except RuntimeError:
                    result = Readiness.check("endpoint_probe_error", freshness=5)
                    self._endpoints[key] = (probe, now, result)
                    return result
            return Readiness.check("endpoint_probe_pending")

    def readiness(self, job, *, start_probe=True):
        if job.requires_ac:
            ac = self.ac_ready()
            if ac is not True:
                return Readiness.check("ac_unknown" if ac is None else "ac_absent")
        if job.idle_seconds:
            idle = self.idle_ready(job.idle_seconds)
            if idle is not True:
                return Readiness.check(
                    "idle_unknown" if idle is None else "user_active"
                )
        minimum = getattr(job, "min_battery_percent", None)
        allow_saver = getattr(job, "allow_battery_saver", True)
        if minimum is not None or not allow_saver:
            status = self.power_status()
            if status is None or status.BatteryFlag == 255:
                return Readiness.check("battery_unknown")
            if not status.BatteryFlag & 128:
                if not allow_saver and status.SystemStatusFlag != 0:
                    return Readiness.check(
                        "battery_saver"
                        if status.SystemStatusFlag == 1
                        else "battery_saver_unknown"
                    )
                if minimum is not None:
                    if status.BatteryLifePercent == 255:
                        return Readiness.check("battery_unknown")
                    if status.BatteryLifePercent < minimum:
                        return Readiness.check("battery_low")
        if job.requires_network:
            with self._probe_lock:
                if self._network and time.monotonic() < self._network.fresh_until:
                    if not self._network.ready:
                        return self._network
                else:
                    if start_probe and not self._probing:
                        self._probing = True
                        try:
                            threading.Thread(
                                target=self._probe_network,
                                name="LaptopScheduler-network",
                                daemon=True,
                            ).start()
                        except RuntimeError:
                            self._probing = False
                            self._network = Readiness.check(
                                "network_probe_error", freshness=5
                            )
                            return self._network
                    return Readiness.check("network_probe_pending", freshness=1)
        endpoint = getattr(job, "endpoint_probe", None)
        if endpoint is not None:
            return self._endpoint(endpoint, start_probe)
        return Readiness.check(None)

    def ready(self, job):
        self._readiness.last = self.readiness(job)
        return self._readiness.last.ready


@dataclass(frozen=True)
class Readiness:
    ready: bool
    reason: str | None
    checked_at: float
    fresh_until: float

    @classmethod
    def check(cls, reason, *, freshness=1):
        return cls(reason is None, reason, time.time(), time.monotonic() + freshness)


def powershell(payload):
    require_windows()
    executable = (
        Path(os.environ["SystemRoot"])
        / "System32/WindowsPowerShell/v1.0/powershell.exe"
    )
    result = subprocess.run(
        [
            str(executable),
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(Path(__file__).with_name("startup.ps1")),
        ],
        input=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        capture_output=True,
        timeout=30,
        check=False,
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.decode("utf-8", errors="replace").strip())
    return json.loads(result.stdout.decode("utf-8-sig"))


def _module_resolves(executable, directory, module):
    try:
        result = subprocess.run(
            [str(executable), "-B", "-c", MODULE_PROBE, module],
            cwd=directory,
            capture_output=True,
            timeout=15,
            check=False,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def startup(
    operation, app_id, token, module=None, working_directory=None, *, expected=None
):
    payload = {
        "operation": operation,
        "name": "LaptopScheduler-" + app_id,
        "owner": "LaptopScheduler:" + token,
    }
    if operation == "install":
        if not isinstance(module, str) or not re.fullmatch(
            MODULE_NAME, module, re.ASCII
        ):
            raise ValueError("module must be an importable dotted Python module name")
        directory = Path(working_directory).resolve(strict=True)
        if not directory.is_dir():
            raise ValueError("working_directory must be a directory")
        executable = Path(sys.executable).with_name("pythonw.exe")
        if not executable.is_file():
            raise FileNotFoundError(
                f"Console-free startup requires pythonw.exe in this Python environment: {executable}"
            )
        if not _module_resolves(executable, directory, module):
            raise ValueError(
                f"Cannot resolve startup module {module!r} using {executable} in {directory}"
            )
        payload.update(
            python=str(executable),
            arguments="-m " + module,
            working_directory=str(directory),
        )
    elif operation == "launch":
        if (
            expected is None
            or not expected.owned
            or not expected.target_resolves
            or expected.reason
        ):
            raise ValueError("Launch requires a healthy startup preflight")
        payload.update(
            python=expected.python,
            arguments=expected.arguments,
            working_directory=expected.working_directory,
        )
    result = powershell(payload)
    if operation == "install":
        result["target_resolves"] = True
    elif operation == "status" and result.get("owned"):
        arguments = result.get("arguments") or ""
        executable = result.get("python")
        directory = result.get("working_directory")
        executable_exists = bool(
            executable and Path(executable).is_absolute() and Path(executable).is_file()
        )
        directory_exists = bool(
            directory and Path(directory).is_absolute() and Path(directory).is_dir()
        )
        pythonw = (
            executable_exists and Path(executable).name.casefold() == "pythonw.exe"
        )
        if result.get("enabled") is False or result.get("state") == "disabled":
            result["reason"] = "task_disabled"
        elif not executable_exists:
            result["reason"] = "interpreter_missing"
        elif not directory_exists:
            result["reason"] = "working_directory_missing"
        elif not pythonw:
            result["reason"] = "task_action_drift"
        elif result.get("configuration_matches") is False:
            result["reason"] = "task_settings_drift"
        if match := re.fullmatch("-m (" + MODULE_NAME + ")", arguments, re.ASCII):
            result["target_resolves"] = bool(
                pythonw
                and directory_exists
                and _module_resolves(executable, directory, match[1])
            )
            if not result["target_resolves"] and not result.get("reason"):
                result["reason"] = "module_unresolved"
        else:
            result.setdefault("reason", "task_action_drift")
    elif operation == "status":
        result["reason"] = (
            "task_wrong_owner" if result.get("registered") else "task_missing"
        )
    return StartupStatus(**result)
