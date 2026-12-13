"""Run a locally configured command inside a kill-on-close Windows Job Object."""

import ctypes
import hashlib
import json
import os
import subprocess
import sys
import time
from ctypes import wintypes
from pathlib import Path

CHILD = """
import json, subprocess, sys
if sys.stdin.buffer.read(1) != b'1':
    sys.exit(1)
try:
    result = subprocess.run(json.loads(sys.argv[1]), stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(result.returncode)
except OSError:
    print('spawn_error')
"""


class CommandFailure(Exception):
    def __init__(self, reason, exit_code=None):
        self.reason = reason
        super().__init__(
            reason if exit_code is None else f"Process exit code {exit_code}"
        )


class BasicLimits(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class ExtendedLimits(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", BasicLimits),
        ("IoInfo", ctypes.c_ulonglong * 6),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


def windows_job():
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    ]
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.CreateJobObjectW(None, None)
    if not handle:
        raise CommandFailure("command_supervision_failed")
    limits = ExtendedLimits()
    limits.BasicLimitInformation.LimitFlags = (
        0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    )
    if not kernel.SetInformationJobObject(
        handle, 9, ctypes.byref(limits), ctypes.sizeof(limits)
    ):
        kernel.CloseHandle(handle)
        raise CommandFailure("command_supervision_failed")
    return kernel, handle


def command_callback(argv, working_directory, timeout, env_keys, cancellation):
    directory = Path(working_directory).resolve(strict=True)
    if not directory.is_dir():
        raise ValueError("working_directory must be a directory")
    if (
        not isinstance(argv, (list, tuple))
        or not argv
        or any(not isinstance(arg, str) or "\0" in arg for arg in argv)
    ):
        raise ValueError("argv must be a nonempty sequence of strings")
    executable = Path(argv[0])
    if not executable.is_absolute():
        executable = directory / executable
    executable = executable.resolve()
    if executable.suffix.lower() not in (".exe", ".com"):
        raise ValueError("Use an .exe or .com file, such as Python with -m, as argv[0]")
    argv = [str(executable), *argv[1:]]
    args = [sys.executable, "-I", "-S", "-c", CHILD, json.dumps(argv)]
    if len(subprocess.list2cmdline(args).encode("utf-16-le")) > 60_000:
        raise ValueError("Command arguments exceed the Windows command-line limit")
    if isinstance(env_keys, str):
        raise ValueError("env_keys must contain environment variable names")
    try:
        env_keys = tuple(env_keys)
    except TypeError as error:
        raise ValueError("env_keys must contain environment variable names") from error
    if any(
        not isinstance(key, str) or not key or "=" in key or "\0" in key
        for key in env_keys
    ):
        raise ValueError("env_keys must contain environment variable names")
    keys = ("SystemRoot", "TEMP", "TMP", *env_keys)
    identity = hashlib.sha256(
        json.dumps([argv, str(directory), timeout, keys]).encode()
    ).hexdigest()

    def invoke():
        if cancellation.is_set():
            raise CommandFailure("command_cancelled")
        kernel, handle = windows_job()
        proc = None
        end = time.monotonic() + timeout
        try:
            try:
                proc = subprocess.Popen(
                    args,
                    cwd=directory,
                    env={key: os.environ[key] for key in keys if key in os.environ},
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    creationflags=subprocess.CREATE_NO_WINDOW,
                )
            except OSError as error:
                raise CommandFailure("command_spawn_failed") from error
            child = kernel.OpenProcess(
                0x0101, False, proc.pid
            )  # PROCESS_SET_QUOTA | PROCESS_TERMINATE
            try:
                if not child or not kernel.AssignProcessToJobObject(handle, child):
                    raise CommandFailure("command_supervision_failed")
            finally:
                if child:
                    kernel.CloseHandle(child)
            if cancellation.is_set():
                raise CommandFailure("command_cancelled")
            if time.monotonic() >= end:
                raise CommandFailure("command_timeout")
            try:
                proc.stdin.write(b"1")
                proc.stdin.close()
            except OSError as error:
                raise CommandFailure("command_spawn_failed") from error
            while proc.poll() is None:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    raise CommandFailure("command_timeout")
                if cancellation.wait(min(0.05, remaining)):
                    raise CommandFailure("command_cancelled")
            reply = proc.stdout.read(32).strip()
            try:
                exit_code = int(reply)
            except ValueError as error:
                raise CommandFailure("command_spawn_failed") from error
            if exit_code:
                raise CommandFailure("command_exit_nonzero", exit_code)
        finally:
            kernel.CloseHandle(handle)
            if proc is not None:
                try:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(timeout=2)
                finally:
                    proc.stdin.close()
                    proc.stdout.close()

    return invoke, identity
