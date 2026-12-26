"""Native control panel for the nine local Kafka n APIs processes."""

import codecs
import os
import sys
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from PyQt6.QtCore import QProcess, QProcessEnvironment, Qt, QTimer
from PyQt6.QtGui import QFontDatabase
from PyQt6.QtWidgets import (
    QApplication,
    QCheckBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QMainWindow,
    QPlainTextEdit,
    QPushButton,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from src.panel_worker import terminate_job

ROOT = Path(__file__).resolve().parents[1]
STOP_TIMEOUT_MS = 15_000
SERVICES = [
    ("Faker", "producer_5_faker"),
    ("Faker", "consumer_5_faker"),
    ("Public APIs", "producer_4_public_apis"),
    ("Public APIs", "consumer_4_public_apis"),
    ("Pi-hole · Local logs", "consumer_1_logs"),
    ("Pi-hole · API logs", "producer_2_api_logs"),
    ("Pi-hole · API logs", "consumer_2_api_logs"),
    ("Pi-hole · API ideas", "producer_3_api_ideas"),
    ("Pi-hole · API ideas", "consumer_3_api_ideas"),
]
COLORS = {
    "Stopped": ("#edf1f6", "#4c5c71"),
    "Starting": ("#e5efff", "#214ea1"),
    "Running": ("#d9f6ec", "#09664c"),
    "Stopping": ("#fff0cf", "#845000"),
    "Failed": ("#ffe3e3", "#a42332"),
}


class ServiceRow:
    def __init__(self, panel, index, name, module):
        self.panel = panel
        self.module = module
        role = module.split("_")[0].title()
        self.target = f"src.{role.lower()}s.{module}"
        self.process = QProcess(panel)
        self.process.setWorkingDirectory(str(ROOT))
        env = QProcessEnvironment.systemEnvironment()
        env.insert("PYTHONIOENCODING", "utf-8")
        self.process.setProcessEnvironment(env)
        self.process.started.connect(self.started)
        self.process.errorOccurred.connect(self.error)
        self.process.finished.connect(self.finished)
        self.process.readyReadStandardOutput.connect(self.read_output)
        self.process.readyReadStandardError.connect(self.read_output)
        self.timer = QTimer(panel)
        self.timer.setSingleShot(True)
        self.timer.timeout.connect(self.force_stop)
        self.restart_pending = False
        self.forced = False

        table = panel.table
        for column, text in enumerate((name, role)):
            item = QTableWidgetItem(text)
            item.setToolTip(self.target)
            table.setItem(index, column, item)
        self.badge = QLabel()
        self.badge.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.badge.setFixedSize(88, 24)
        self.preview = QCheckBox()
        self.preview.setToolTip(
            "Pass --test on launch. External reads may still occur."
        )
        self.start_button = QPushButton("Start")
        self.start_button.setObjectName("start")
        self.start_button.clicked.connect(self.start)
        self.stop_button = QPushButton("Stop")
        self.stop_button.clicked.connect(self.stop)
        self.restart_button = QPushButton("Restart")
        self.restart_button.clicked.connect(lambda: self.stop(restart=True))
        for column, widgets in enumerate(
            [
                (self.badge,),
                (self.preview,),
                (self.start_button, self.stop_button, self.restart_button),
            ],
            2,
        ):
            cell = QWidget()
            layout = QHBoxLayout(cell)
            layout.setContentsMargins(4, 0, 4, 0)
            layout.setAlignment(Qt.AlignmentFlag.AlignCenter)
            for widget in widgets:
                layout.addWidget(widget)
            table.setCellWidget(index, column, cell)
        self.set_state("Stopped")

    def set_state(self, state):
        self.state = state
        self.badge.setText(state)
        bg, fg = COLORS[state]
        self.badge.setStyleSheet(
            f"background:{bg}; color:{fg}; border-radius:10px; font-weight:600"
        )
        idle = state in ("Stopped", "Failed") and not self.panel.closing
        self.start_button.setEnabled(idle)
        self.preview.setEnabled(idle)
        self.stop_button.setEnabled(state == "Running")
        self.restart_button.setEnabled(state == "Running" and not self.panel.closing)
        self.panel.update_status()

    def log(self, text, channel="panel"):
        self.panel.log(self.module, channel, text)

    def start(self):
        if self.panel.closing or self.state not in ("Stopped", "Failed"):
            return
        self.job = "KafkaPanel-" + uuid4().hex
        self.forced = False
        self.decoders = {
            key: codecs.getincrementaldecoder("utf-8")("replace")
            for key in ("stdout", "stderr")
        }
        self.set_state("Starting")
        args = ["-u", "-m", "src.panel_worker", self.job, self.target]
        if self.preview.isChecked():
            args.append("--test")
        self.log("Starting in test mode" if self.preview.isChecked() else "Starting")
        self.process.start(sys.executable, args)

    def started(self):
        if self.panel.closing:
            self.stop()
        else:
            self.set_state("Running")
            self.log("Started")

    def stop(self, restart=False):
        if self.state not in ("Starting", "Running"):
            return
        if self.process.state() == QProcess.ProcessState.Starting:
            return  # started() handles window closure during launch.
        self.restart_pending = restart and not self.panel.closing
        self.set_state("Stopping")
        self.log("Restart requested" if self.restart_pending else "Stop requested")
        self.process.write(b"q")
        self.timer.start(STOP_TIMEOUT_MS)

    def force_stop(self):
        if (
            self.state != "Stopping"
            or self.process.state() == QProcess.ProcessState.NotRunning
        ):
            return
        self.forced = True
        self.log("Stop timed out. Forcing this process to exit.")
        if os.name == "nt":
            try:
                if terminate_job(self.job):
                    return
            except OSError as exc:
                self.log(str(exc), "stderr")
                self.timer.start(1000)
                return
        self.process.kill()

    def read_output(self, final=False):
        for channel, read in (
            ("stdout", self.process.readAllStandardOutput),
            ("stderr", self.process.readAllStandardError),
        ):
            text = self.decoders[channel].decode(bytes(read()), final=final)
            if text:
                self.log(text.rstrip("\r\n"), channel)

    def error(self, error):
        self.log(self.process.errorString(), "stderr")
        if error == QProcess.ProcessError.FailedToStart:
            self.timer.stop()
            self.set_state("Failed")

    def finished(self, code, status):
        self.timer.stop()
        self.read_output(final=True)
        expected = self.state == "Stopping"
        self.log(f"Exited with code {code} ({status.name})")
        failed = not expected or (code != 0 and not self.forced)
        self.set_state("Failed" if failed else "Stopped")
        if self.restart_pending:
            self.restart_pending = False
            if not self.panel.closing:
                QTimer.singleShot(0, self.start)


class ServiceControl(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Kafka n APIs | Control Panel")
        self.resize(970, 800)
        self.closing = False
        self.rows = []
        root = QWidget()
        self.setCentralWidget(root)
        layout = QVBoxLayout(root)
        layout.setContentsMargins(22, 18, 22, 20)
        header = QHBoxLayout()
        title = QLabel("Kafka n APIs")
        title.setObjectName("title")
        header.addWidget(title)
        header.addStretch()
        self.summary = QLabel()
        header.addWidget(self.summary)
        layout.addLayout(header)
        layout.addWidget(
            QLabel("Local processes   /   Only processes started here are managed.")
        )
        split = QSplitter(Qt.Orientation.Vertical)
        layout.addWidget(split, 1)
        self.table = QTableWidget(len(SERVICES), 5)
        self.table.setHorizontalHeaderLabels(
            ["Pipeline", "Role", "Status", "Test", "Actions"]
        )
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.table.setSelectionMode(QTableWidget.SelectionMode.NoSelection)
        self.table.setShowGrid(False)
        self.table.setAlternatingRowColors(True)
        self.table.verticalHeader().hide()
        self.table.verticalHeader().setDefaultSectionSize(45)
        columns = self.table.horizontalHeader()
        columns.setSectionResizeMode(QHeaderView.ResizeMode.Fixed)
        columns.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        columns.setMinimumSectionSize(60)
        for i, width in enumerate([125, 120, 66, 288], 1):
            self.table.setColumnWidth(i, width)
        self.table.setMinimumHeight(170)
        split.addWidget(self.table)
        for index, (name, module) in enumerate(SERVICES):
            self.rows.append(ServiceRow(self, index, name, module))
        output = QWidget()
        logs = QVBoxLayout(output)
        logs.setContentsMargins(0, 6, 0, 0)
        tools = QHBoxLayout()
        tools.addWidget(QLabel("Process log"))
        tools.addStretch()
        clear = QPushButton("Clear")
        tools.addWidget(clear)
        logs.addLayout(tools)
        self.console = QPlainTextEdit()
        self.console.setReadOnly(True)
        self.console.setMaximumBlockCount(2000)
        self.console.setFont(
            QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont)
        )
        self.console.setMinimumHeight(90)
        clear.clicked.connect(self.console.clear)
        logs.addWidget(self.console)
        split.addWidget(output)
        split.setSizes([465, 230])
        self.setStyleSheet("""
            QMainWindow, QWidget#central { background: #f3f6fa; }
            QLabel { color: #33465e; font-size: 14px; }
            QLabel#title { font-size: 26px; font-weight: 700; color: #152b43; }
            QTableWidget { background: white; alternate-background-color: #f7f9fc;
              border: 1px solid #d9e2ec; color: #203750; font-size: 14px; }
            QTableWidget::item { padding-left: 10px; }
            QHeaderView::section { background: #e6edf5; color: #354a63;
              padding: 9px; border: none; font-weight: 600; }
            QPushButton { background: white; color: #253c55; border: 1px solid #bdcbd9;
              border-radius: 5px; padding: 5px 12px; min-width: 48px; }
            QPushButton:hover { background: #e2edf9; }
            QPushButton#start:enabled { background: #086b62; border-color: #086b62; color: white; }
            QPushButton#start:hover { background: #05554e; }
            QPushButton:disabled { color: #8694a5; background: #edf1f6; border-color: #e1e7ef; }
            QPlainTextEdit { color: #d9e9f7; background: #132437; padding: 10px; border-radius: 6px; }
        """)
        self.update_status()

    def log(self, module, channel, text):
        stamp = datetime.now().strftime("%H:%M:%S")
        prefix = f"{stamp}  {module}  {channel} | "
        lines = text[-65536:].splitlines()[-500:]
        if lines:
            self.console.appendPlainText("\n".join(prefix + line for line in lines))

    def update_status(self):
        running = sum(row.state == "Running" for row in self.rows)
        self.summary.setText(f"{running} running  /  {len(SERVICES)} local processes")
        if self.closing and all(
            row.state in ("Stopped", "Failed") for row in self.rows
        ):
            QTimer.singleShot(0, self.close)

    def closeEvent(self, event):
        self.closing = True
        active = [row for row in self.rows if row.state not in ("Stopped", "Failed")]
        if not active:
            event.accept()
            return
        event.ignore()
        self.table.setEnabled(False)
        for row in active:
            row.restart_pending = False
            row.stop()


def main():
    app = QApplication(sys.argv)
    window = ServiceControl()
    window.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
