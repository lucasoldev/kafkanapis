"""Run one local module with a private stop channel supplied by QProcess."""

import _thread
import os
import runpy
import sys
import threading

if os.name == "nt":
    from ctypes import WinDLL, WinError, wintypes

    kernel = WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.OpenJobObjectW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
    kernel.OpenJobObjectW.restype = wintypes.HANDLE
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]


def join_job(name):
    # A Windows venv may launch the interpreter behind a forwarding executable.
    # Only the interpreter joins this per-launch job. Keep it alive until exit.
    job = kernel.CreateJobObjectW(None, name)
    if not job or not kernel.AssignProcessToJobObject(job, kernel.GetCurrentProcess()):
        raise WinError()


def terminate_job(name):
    """Terminate this launch's interpreter, never a process found by PID or title."""
    job = kernel.OpenJobObjectW(0x0008, False, name)  # JOB_OBJECT_TERMINATE
    if not job:
        return False
    try:
        if not kernel.TerminateJobObject(job, 1):
            raise WinError()
        return True
    finally:
        kernel.CloseHandle(job)


def watch_input():
    # A stop request or a closed parent pipe follows the scripts' Ctrl+C path.
    os.read(0, 1)
    _thread.interrupt_main()


def main():
    _, job, module, *args = sys.argv
    if os.name == "nt":
        join_job(job)
    sys.argv = [module, *args]
    threading.Thread(target=watch_input, daemon=True).start()
    try:
        runpy.run_module(module, run_name="__main__", alter_sys=True)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
