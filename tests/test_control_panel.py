"""Exercise the panel with disposable Python modules and no network access."""

import os
import subprocess
import sys
import time

import pytest

pytest.importorskip("PyQt6")
from PyQt6.QtCore import QProcess, QTimer
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication

from src import control_panel as panel


@pytest.fixture(scope="module")
def app():
    application = QApplication.instance() or QApplication(
        ["tests", "-platform", "offscreen"]
    )
    application.setQuitOnLastWindowClosed(False)
    return application


def until(check, timeout=12):
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "Timed out waiting for the panel"
        QTest.qWait(20)


@pytest.fixture
def window(app, tmp_path, monkeypatch):
    # The real panel worker runs the fixture module through the test interpreter.
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    (tmp_path / "sample_worker.py").write_text(
        """
import os, sys, time
from pathlib import Path
folder = Path(__file__).parent
print("ready", os.getpid(), sys.argv[1:], flush=True)
print("café ☕", file=sys.stderr, flush=True)
try:
    while not (folder / "done").exists():
        time.sleep(0.02)
except KeyboardInterrupt:
    print("clean exit", flush=True)
""",
        encoding="utf-8",
    )
    widget = panel.ServiceControl()
    widget.show()
    for row in widget.rows:
        row.target = "sample_worker"
    yield widget
    (tmp_path / "done").touch()
    widget.close()
    until(lambda: not widget.isVisible(), 20)
    widget.deleteLater()


def test_restart_and_external_process(window, tmp_path):
    external = subprocess.Popen(
        [sys.executable, "-m", "sample_worker"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=dict(os.environ, PYTHONIOENCODING="utf-8"),
    )
    try:
        assert external.stdout.readline().startswith(b"ready")
        assert len(window.rows) == 9
        assert all(r.state == "Stopped" for r in window.rows)
        row = window.rows[0]
        row.preview.click()
        row.start_button.click()
        row.start()
        text = window.console.toPlainText
        until(lambda: "café ☕" in text())
        assert "producer_5_faker  stdout | ready" in text()
        assert "stderr | café ☕" in text() and "--test" in text()
        assert text().count("ready") == 1
        first = row.process.processId()
        row.restart_button.click()
        row.restart_button.click()
        row.start()
        until(lambda: text().count("ready") == 2)
        assert first != row.process.processId()
        assert text().index("clean exit") < text().rindex("ready")
        row.stop_button.click()
        until(lambda: row.state == "Stopped")
        assert text().count("clean exit") == 2
        assert not row.forced and external.poll() is None
        window.close()
        assert external.poll() is None
    finally:
        (tmp_path / "done").touch()
        external.wait(timeout=10)


def test_close_cancels_restart_and_new_launch(window):
    first, second = window.rows[:2]
    first.start()
    until(lambda: "ready" in window.console.toPlainText())
    first.stop(restart=True)
    second.start()
    window.close()
    until(lambda: not window.isVisible())
    assert window.console.toPlainText().count("Restart requested") == 1
    assert all(
        r.process.state() == QProcess.ProcessState.NotRunning for r in window.rows
    )
    assert window.console.toPlainText().count("producer_5_faker  panel | Starting") == 1


def test_timeout_only_stops_owned_process(window, monkeypatch, tmp_path):
    (tmp_path / "stubborn.py").write_text("""
import signal, time
from pathlib import Path
signal.signal(signal.SIGINT, signal.SIG_IGN)
print("ignoring stop", flush=True)
end = time.monotonic() + 15
while time.monotonic() < end:
    Path(__file__).with_name("heartbeat").write_text(str(time.monotonic()))
    time.sleep(0.03)
""")
    monkeypatch.setattr(panel, "STOP_TIMEOUT_MS", 350)
    row = window.rows[1]
    row.target = "stubborn"
    row.start()
    heartbeat = tmp_path / "heartbeat"
    until(lambda: heartbeat.exists())
    ticks = []
    QTimer.singleShot(50, lambda: ticks.append(row.state))
    row.stop_button.click()
    until(lambda: row.state == "Stopped")
    assert ticks == ["Stopping"] and row.forced
    assert "Stop timed out" in window.console.toPlainText()
    last = heartbeat.read_bytes()
    QTest.qWait(250)
    assert heartbeat.read_bytes() == last


def test_failure_is_recoverable_and_history_is_bounded(window, tmp_path, monkeypatch):
    row = window.rows[2]
    with monkeypatch.context() as isolated:
        isolated.setattr(sys, "executable", str(tmp_path / "missing.exe"))
        row.start()
        until(lambda: row.state == "Failed")
    row.target = "missing_pipeline_xyz"
    row.start()
    until(lambda: row.state == "Failed")
    assert "missing_pipeline_xyz" in window.console.toPlainText()
    assert "Exited with code" in window.console.toPlainText()
    row.target = "sample_worker"
    row.start()
    until(lambda: "ready" in window.console.toPlainText())
    for _ in range(6):
        row.log("one line\n" * 500)
    assert window.console.document().blockCount() <= 2000
    row.stop()
    until(lambda: row.state == "Stopped")


def test_real_faker_preview(window):
    row = window.rows[0]
    row.target = "src.producers.producer_5_faker"
    row.preview.setChecked(True)
    row.start_button.click()
    until(lambda: "event_id" in window.console.toPlainText())
    assert "TEST MODE" in window.console.toPlainText()
    row.stop_button.click()
    until(lambda: row.state == "Stopped")
    assert not row.forced
    assert "Producer interrupted." in window.console.toPlainText()
