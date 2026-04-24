from __future__ import annotations

import math
import random
import re
import queue
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import List, Protocol


PADDLE_NAMES = ("Paddle1", "Paddle2", "Paddle3")
DEFAULT_KINESIS_DIR = Path(r"C:\Program Files\Thorlabs\Kinesis")
DEFAULT_SERIAL_NUMBER = "38194304"
DEFAULT_MOVE_POSITION = Decimal("10")
DEFAULT_MODULATION_FREQUENCY = Decimal("1000000")
DEFAULT_SCOPE_RESOURCE = "USB0::0x0699::0x0408::C032947::INSTR"
DEFAULT_SWEEP_SPAN = Decimal("100000")
DEFAULT_RBW = Decimal("1000")
DEFAULT_AVG_COUNT = 1
DEFAULT_DWELL_S = 0.15

FREQUENCY_UNIT_FACTORS = {
    "Hz": 1.0,
    "kHz": 1e3,
    "MHz": 1e6,
    "GHz": 1e9,
}


def to_decimal(value: str | int | float | Decimal) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def format_decimal(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def clamp(value: int, low: int, high: int) -> int:
    return max(low, min(high, value))


def frequency_to_hz(value: str | int | float | Decimal, unit: str) -> float:
    if unit not in FREQUENCY_UNIT_FACTORS:
        raise ValueError(f"Unbekannte Frequenzeinheit: {unit}")
    return float(to_decimal(value)) * FREQUENCY_UNIT_FACTORS[unit]


def normalize_step(start: Decimal, stop: Decimal, step: Decimal) -> Decimal:
    if step == 0:
        raise ValueError("Step darf nicht 0 sein")
    if start < stop and step < 0:
        return -step
    if start > stop and step > 0:
        return -step
    return step


def generate_sweep_positions(start: Decimal, stop: Decimal, step: Decimal) -> list[Decimal]:
    step = normalize_step(start, stop, step)
    positions: list[Decimal] = []
    current = start
    while (step > 0 and current <= stop) or (step < 0 and current >= stop):
        positions.append(current)
        current += step
    return positions


def generate_nested_sweep_positions(
    outer_start: Decimal,
    outer_stop: Decimal,
    outer_step: Decimal,
    inner_start: Decimal,
    inner_stop: Decimal,
    inner_step: Decimal,
) -> list[tuple[Decimal, Decimal]]:
    outer_positions = generate_sweep_positions(outer_start, outer_stop, outer_step)
    inner_positions = generate_sweep_positions(inner_start, inner_stop, inner_step)
    return [(outer_pos, inner_pos) for outer_pos in outer_positions for inner_pos in inner_positions]


@dataclass(frozen=True)
class MeasurementConfig:
    scope_resource: str
    modulation_frequency_hz: float
    subwindow_span_hz: float
    rbw_hz: float
    avg_count: int
    dwell_s: float
    use_mock: bool


@dataclass(frozen=True)
class MeasurementPoint:
    index: int
    outer_position: Decimal
    inner_position: Decimal
    amplitude_dbm: float


@dataclass(frozen=True)
class SweepConfig:
    outer_paddle_name: str
    inner_paddle_name: str
    outer_start: Decimal
    outer_stop: Decimal
    outer_step: Decimal
    inner_start: Decimal
    inner_stop: Decimal
    inner_step: Decimal
    dwell_ms: int
    measurement: MeasurementConfig


class KinesisPolarizerBackend:
    def __init__(self, dll_dir: Path = DEFAULT_KINESIS_DIR) -> None:
        self._dll_dir = Path(dll_dir)
        self._lock = threading.Lock()
        self._device = None
        self._serial_number = ""
        self._description = ""
        self._loaded = False
        self._clr = None
        self._DeviceManagerCLI = None
        self._Polarizer = None
        self._PolarizerPaddles = None
        self._NetDecimal = None

    @property
    def is_connected(self) -> bool:
        return self._device is not None

    @property
    def serial_number(self) -> str:
        return self._serial_number

    @property
    def description(self) -> str:
        return self._description

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return

        try:
            import clr  # type: ignore
        except Exception as exc:  # pragma: no cover - dependency specific
            raise RuntimeError(
                "pythonnet/clr ist nicht verfügbar. Bitte pythonnet installieren und Kinesis bereitstellen."
            ) from exc

        dlls = [
            self._dll_dir / "Thorlabs.MotionControl.DeviceManagerCLI.dll",
            self._dll_dir / "Thorlabs.MotionControl.GenericMotorCLI.dll",
            self._dll_dir / "Thorlabs.MotionControl.PolarizerCLI.dll",
        ]
        missing = [str(path) for path in dlls if not path.exists()]
        if missing:
            raise FileNotFoundError(
                "Kinesis-DLLs nicht gefunden. Prüfe die Installation unter "
                f"{self._dll_dir}\nFehlend: " + ", ".join(missing)
            )

        for dll in dlls:
            clr.AddReference(str(dll))  # type: ignore[attr-defined]

        from System import Decimal as NetDecimal  # type: ignore
        from System.Globalization import CultureInfo  # type: ignore
        from Thorlabs.MotionControl.DeviceManagerCLI import DeviceManagerCLI  # type: ignore
        from Thorlabs.MotionControl.PolarizerCLI import Polarizer, PolarizerPaddles  # type: ignore

        self._clr = clr
        self._DeviceManagerCLI = DeviceManagerCLI
        self._Polarizer = Polarizer
        self._PolarizerPaddles = PolarizerPaddles
        self._NetDecimal = NetDecimal
        self._InvariantCulture = CultureInfo.InvariantCulture
        self._loaded = True

    def _require_device(self):
        if self._device is None:
            raise RuntimeError("Nicht verbunden")
        return self._device

    def _paddle_enum(self, paddle_name: str):
        self._ensure_loaded()
        if paddle_name not in PADDLE_NAMES:
            raise ValueError(f"Unbekannter Paddle-Wert: {paddle_name}")
        return getattr(self._PolarizerPaddles, paddle_name)

    def _to_net_decimal(self, value: Decimal):
        return self._NetDecimal.Parse(format_decimal(value), self._InvariantCulture)

    def connect(self, serial_number: str) -> str:
        with self._lock:
            if self.is_connected:
                return self._description or self._serial_number

            self._ensure_loaded()
            if not serial_number.strip():
                raise ValueError("Seriennummer darf nicht leer sein")

            self._serial_number = serial_number.strip()
            self._DeviceManagerCLI.BuildDeviceList()
            device = self._Polarizer.CreatePolarizer(self._serial_number)
            device.Connect(self._serial_number)

            if not device.IsSettingsInitialized():
                device.WaitForSettingsInitialized(10000)
            if not device.IsSettingsInitialized():
                raise RuntimeError("Geräteeinstellungen konnten nicht initialisiert werden")

            device.StartPolling(250)
            time.sleep(0.25)
            device.EnableDevice()
            time.sleep(0.25)

            info = device.GetDeviceInfo()
            self._description = getattr(info, "Description", "") or f"Polarizer {self._serial_number}"
            self._device = device
            return self._description

    def disconnect(self) -> None:
        with self._lock:
            device = self._device
            self._device = None
            self._description = ""
            self._serial_number = ""
            if device is None:
                return
            try:
                try:
                    device.StopPolling()
                except Exception:
                    pass
                device.Disconnect()
            finally:
                pass

    def home(self, paddle_name: str, timeout_ms: int = 60000) -> None:
        with self._lock:
            device = self._require_device()
            paddle = self._paddle_enum(paddle_name)
            device.Home(paddle, timeout_ms)

    def move_to(self, position: Decimal, paddle_name: str, timeout_ms: int = 60000) -> None:
        with self._lock:
            device = self._require_device()
            paddle = self._paddle_enum(paddle_name)
            net_position = self._to_net_decimal(position)
            device.MoveTo(net_position, paddle, timeout_ms)


class MeasurementClient(Protocol):
    def connect(self, config: MeasurementConfig) -> None:
        ...

    def disconnect(self) -> None:
        ...


    def configure_scope_window(self, center_hz: float, span_hz: float, rbw_hz: float, avg_count: int) -> None:
        ...

    def acquire_window(self, dwell_s: float) -> None:
        ...

    def read_amplitude_at_hz(self, frequency_hz: float) -> float:
        ...


class MockMeasurementClient:
    def __init__(self) -> None:
        self.current_center_hz = 0.0
        self.current_span_hz = 0.0
        self.current_rbw_hz = 0.0

    def connect(self, config: MeasurementConfig) -> None:
        pass

    def disconnect(self) -> None:
        return

    def configure_scope_window(self, center_hz: float, span_hz: float, rbw_hz: float, avg_count: int) -> None:
        self.current_center_hz = center_hz
        self.current_span_hz = span_hz
        self.current_rbw_hz = rbw_hz

    def acquire_window(self, dwell_s: float) -> None:
        time.sleep(min(max(dwell_s, 0.01), 0.1))

    def read_amplitude_at_hz(self, frequency_hz: float) -> float:
        f0 = self.current_center_hz or frequency_hz
        sigma = max(self.current_span_hz, 1.0) / 6.0
        peak = -65.0 + 30.0 * math.exp(-0.5 * ((frequency_hz - f0) / max(sigma, 1.0)) ** 2)
        awg_coupling = 8.0 * math.exp(-0.5 * ((frequency_hz - 1e6) / 20e3) ** 2)
        rbw_penalty = -2.5 * math.log10(max(self.current_rbw_hz, 1.0) / 1e3)
        noise = random.uniform(-0.7, 0.7)
        return peak + awg_coupling + rbw_penalty + noise


class TektronixVisaClient:
    def __init__(self) -> None:
        self.rm = None
        self.scope = None
        self.scope_idn = ""
        self._last_center_hz = 0.0
        self._last_span_hz = 0.0
        self._trace_unit = ""

    def connect(self, config: MeasurementConfig) -> None:
        try:
            import pyvisa
        except ImportError as exc:
            raise RuntimeError("pyvisa ist nicht installiert. Bitte requirements installieren.") from exc

        self.rm = pyvisa.ResourceManager()
        self.scope = self.rm.open_resource(config.scope_resource)
        self.scope.timeout = 10000
        try:
            self.scope_idn = self.scope.query("*IDN?").strip()  # type: ignore[attr-defined]
        except Exception:
            self.scope_idn = config.scope_resource
        self.scope.write("HEADer 0")  # type: ignore[attr-defined]
        self.scope.write("VERBose 0")  # type: ignore[attr-defined]
        self.scope.write("SELect:RF_NORMal 1")  # type: ignore[attr-defined]
        self.scope.write("DATa:SOUrce RF_NORMal")  # type: ignore[attr-defined]
        self.scope.write("DATa:ENCdg ASCii")  # type: ignore[attr-defined]
        self.scope.write("DATa:WIDth 1")  # type: ignore[attr-defined]
        self.scope.write("DATa:STARt 1")  # type: ignore[attr-defined]
        self.scope.write("DATa:STOP 10000")  # type: ignore[attr-defined]
        self.scope.write("WFMOutpre:ENCdg ASCii")  # type: ignore[attr-defined]
        self.scope.write("WFMOutpre:BYT_Nr 4")  # type: ignore[attr-defined]
        self._trace_unit = self._detect_trace_unit()

    def disconnect(self) -> None:
        if self.scope is not None:
            try:
                self.scope.close()
            except Exception:
                pass
        if self.rm is not None:
            try:
                self.rm.close()
            except Exception:
                pass


    def configure_scope_window(self, center_hz: float, span_hz: float, rbw_hz: float, avg_count: int) -> None:
        self._last_center_hz = center_hz
        self._last_span_hz = span_hz
        self.scope.write("ACQUIRE:STATE OFF")  # type: ignore[attr-defined]
        self.scope.write("ACQUIRE:STOPAFTER SEQUENCE")  # type: ignore[attr-defined]
        self.scope.write(f"ACQuire:NUMAVG {max(1, int(avg_count))}")  # type: ignore[attr-defined]
        self.scope.write(f"RF:FREQuency {center_hz}")  # type: ignore[attr-defined]
        self.scope.write(f"RF:SPAN {span_hz}")  # type: ignore[attr-defined]
        self.scope.write(f"RF:RBW {rbw_hz}")  # type: ignore[attr-defined]
        self.scope.write("RF:MARKER1:STATE ON")  # type: ignore[attr-defined]

    def acquire_window(self, dwell_s: float) -> None:
        self.scope.write("ACQUIRE:STATE RUN")  # type: ignore[attr-defined]
        try:
            self.scope.query("*OPC?")  # type: ignore[attr-defined]
        except Exception:
            time.sleep(max(0.05, dwell_s))

    def read_amplitude_at_hz(self, frequency_hz: float) -> float:
        values = self._read_curve_values()
        if not values:
            raise RuntimeError(
                f"[{self.scope_idn or 'scope'}] Trace-Auswertung fehlgeschlagen: keine numerischen Daten von CURVE? erhalten."
            )

        center_hz = self._last_center_hz or frequency_hz
        span_hz = self._last_span_hz or max(1.0, frequency_hz * 0.01)
        start_hz = center_hz - 0.5 * span_hz
        stop_hz = center_hz + 0.5 * span_hz
        if len(values) == 1:
            return values[0]

        if frequency_hz <= start_hz:
            return values[0]
        if frequency_hz >= stop_hz:
            return values[-1]

        idx = int(round((frequency_hz - start_hz) / (stop_hz - start_hz) * (len(values) - 1)))
        idx = max(0, min(len(values) - 1, idx))
        return self._value_to_dbm(values[idx])

    def _detect_trace_unit(self) -> str:
        for cmd in ("WFMOutpre:YUNit?", "WFMOutpre:YUN?", "RF:UNIts?", "RF:VERTical:UNIts?"):
            try:
                unit = self.scope.query(cmd).strip()  # type: ignore[attr-defined]
                if unit:
                    return unit.strip('"').upper()
            except Exception:
                continue
        return ""

    def _value_to_dbm(self, value: float) -> float:
        unit = (self._trace_unit or "").upper()

        if "DBM" in unit:
            return value
        if "MW" in unit:
            if value <= 0:
                return float("-inf")
            return 10.0 * math.log10(value)
        if "W" in unit:
            if value <= 0:
                return float("-inf")
            return 10.0 * math.log10(value / 1e-3)

        if value > 0 and value < 1.0:
            return 10.0 * math.log10(value / 1e-3)
        return value

    def _read_curve_values(self) -> List[float]:
        errors: List[str] = []

        try:
            raw = self.scope.query("CURVE?")  # type: ignore[attr-defined]
            values = self._parse_curve_text(raw)
            if values:
                return values
        except Exception as exc:
            errors.append(f"CURVE? direct: {exc}")

        try:
            method = getattr(self.scope, "query_ascii_values")  # type: ignore[attr-defined]
            data = method("CURVE?", separator=",")
            values = [float(v) for v in data]
            if values:
                return values
        except Exception as exc:
            errors.append(f"query_ascii_values: {exc}")

        raise RuntimeError(
            f"[{self.scope_idn or 'scope'}] Konnte Trace nicht lesen. Details: {' | '.join(errors)}"
        )

    @staticmethod
    def _parse_curve_text(raw: str) -> List[float]:
        text = raw.strip()
        if not text:
            return []

        if text.startswith("#") and len(text) > 2 and text[1].isdigit():
            n_digits = int(text[1])
            if len(text) >= 2 + n_digits:
                payload_len = int(text[2:2 + n_digits])
                payload = text[2 + n_digits:2 + n_digits + payload_len]
                text = payload

        values: List[float] = []
        for token in re.split(r"[,\s]+", text):
            if not token:
                continue
            try:
                values.append(float(token))
            except ValueError:
                continue

        return values


def run_gui() -> None:
    from PyQt5 import QtCore, QtWidgets
    import pyqtgraph as pg

    class MainWindow(QtWidgets.QMainWindow):
        def __init__(self) -> None:
            super().__init__()
            self.setWindowTitle("MPC220/MPC320 Kinesis Controller")
            self.resize(1040, 860)

            self.events: "queue.Queue[tuple[str, object]]" = queue.Queue()
            self.backend = KinesisPolarizerBackend()
            self.sweep_stop_event = threading.Event()
            self.sweep_thread: threading.Thread | None = None
            self.sweep_x: list[int] = []
            self.sweep_y: list[float] = []

            self._build_ui(pg)
            self.poll_timer = QtCore.QTimer(self)
            self.poll_timer.timeout.connect(self._poll_events)
            self.poll_timer.start(50)
            self._log("GUI bereit. Kinesis-DLLs werden erst beim Verbinden geladen.")

        def _build_ui(self, pg_module) -> None:
            central = QtWidgets.QWidget(self)
            self.setCentralWidget(central)
            root_layout = QtWidgets.QHBoxLayout(central)

            def add_freq_field(layout: QtWidgets.QGridLayout | QtWidgets.QFormLayout, label: str, default_value: str, default_unit: str = "Hz"):
                container = QtWidgets.QWidget()
                container_layout = QtWidgets.QHBoxLayout(container)
                container_layout.setContentsMargins(0, 0, 0, 0)
                container_layout.setSpacing(6)
                edit = QtWidgets.QLineEdit(default_value)
                unit = QtWidgets.QComboBox()
                unit.addItems(["Hz", "kHz", "MHz", "GHz"])
                unit.setCurrentText(default_unit)
                container_layout.addWidget(edit, 1)
                container_layout.addWidget(unit, 0)
                if isinstance(layout, QtWidgets.QFormLayout):
                    layout.addRow(label, container)
                else:
                    layout.addWidget(QtWidgets.QLabel(label), layout.rowCount(), 0)
                    layout.addWidget(container, layout.rowCount() - 1, 1)
                return edit, unit

            # Left column: all input controls in a narrow panel.
            left_panel = QtWidgets.QWidget()
            left_panel.setMinimumWidth(360)
            left_panel.setMaximumWidth(520)
            left_layout = QtWidgets.QVBoxLayout(left_panel)

            conn_group = QtWidgets.QGroupBox("Kinesis Verbindung")
            conn_layout = QtWidgets.QGridLayout(conn_group)

            conn_layout.addWidget(QtWidgets.QLabel("Seriennummer"), 0, 0)
            self.serial_edit = QtWidgets.QLineEdit(DEFAULT_SERIAL_NUMBER)
            conn_layout.addWidget(self.serial_edit, 0, 1)

            conn_layout.addWidget(QtWidgets.QLabel("DLL-Pfad"), 1, 0)
            self.dll_dir_edit = QtWidgets.QLineEdit(str(DEFAULT_KINESIS_DIR))
            conn_layout.addWidget(self.dll_dir_edit, 1, 1)

            connect_button = QtWidgets.QPushButton("Verbinden")
            connect_button.clicked.connect(self.connect_device)
            conn_layout.addWidget(connect_button, 0, 2)

            disconnect_button = QtWidgets.QPushButton("Trennen")
            disconnect_button.clicked.connect(self.disconnect_device)
            conn_layout.addWidget(disconnect_button, 1, 2)

            params_group = QtWidgets.QGroupBox("Paddle Steuerung")
            params_layout = QtWidgets.QGridLayout(params_group)

            self.paddle_combo = QtWidgets.QComboBox()
            self.paddle_combo.addItems(PADDLE_NAMES)
            params_layout.addWidget(QtWidgets.QLabel("Paddle"), 0, 0)
            params_layout.addWidget(self.paddle_combo, 0, 1)

            self.move_position_edit = self._add_labeled_line_edit(
                params_layout, "Move Position (deg)", format_decimal(DEFAULT_MOVE_POSITION), 1
            )

            home_button = QtWidgets.QPushButton("Home Paddle")
            home_button.clicked.connect(self.home_selected)
            params_layout.addWidget(home_button, 0, 2)

            move_button = QtWidgets.QPushButton("Move To")
            move_button.clicked.connect(self.move_selected)
            params_layout.addWidget(move_button, 1, 2)

            measurement_group = QtWidgets.QGroupBox("Messung / Scope")
            measurement_layout = QtWidgets.QGridLayout(measurement_group)

            self.scope_resource_edit = self._add_labeled_line_edit(
                measurement_layout, "Scope VISA Resource", DEFAULT_SCOPE_RESOURCE, 0
            )

            self.mod_freq_edit, self.mod_freq_unit = add_freq_field(
                measurement_layout,
                "Modulation Frequency",
                format_decimal(DEFAULT_MODULATION_FREQUENCY / Decimal("1000000")),
                "MHz",
            )
            self.span_edit, self.span_unit = add_freq_field(
                measurement_layout,
                "Scope Span",
                format_decimal(DEFAULT_SWEEP_SPAN / Decimal("1000")),
                "kHz",
            )
            self.rbw_edit, self.rbw_unit = add_freq_field(
                measurement_layout,
                "RBW",
                format_decimal(DEFAULT_RBW / Decimal("1000")),
                "kHz",
            )
            self.avg_count_edit = self._add_labeled_line_edit(measurement_layout, "Averages", str(DEFAULT_AVG_COUNT), 4)
            self.dwell_s_edit = self._add_labeled_line_edit(measurement_layout, "Dwell per window (s)", str(DEFAULT_DWELL_S), 5)

            self.use_mock_measurement = QtWidgets.QCheckBox("Mock measurement mode")
            self.use_mock_measurement.setChecked(True)
            measurement_layout.addWidget(self.use_mock_measurement, 6, 0, 1, 2)

            sweep_group = QtWidgets.QGroupBox("2-Fach Sweep")
            sweep_layout = QtWidgets.QGridLayout(sweep_group)

            self.outer_paddle_combo = QtWidgets.QComboBox()
            self.outer_paddle_combo.addItems(PADDLE_NAMES)
            self.outer_paddle_combo.setCurrentText("Paddle1")
            self.inner_paddle_combo = QtWidgets.QComboBox()
            self.inner_paddle_combo.addItems(PADDLE_NAMES)
            self.inner_paddle_combo.setCurrentText("Paddle2")

            sweep_layout.addWidget(QtWidgets.QLabel("Outer Paddle"), 0, 0)
            sweep_layout.addWidget(self.outer_paddle_combo, 0, 1)
            sweep_layout.addWidget(QtWidgets.QLabel("Inner Paddle"), 1, 0)
            sweep_layout.addWidget(self.inner_paddle_combo, 1, 1)

            self.outer_start_edit = self._add_labeled_line_edit(sweep_layout, "Outer Start (deg)", "0", 2)
            self.outer_stop_edit = self._add_labeled_line_edit(sweep_layout, "Outer Stop (deg)", "170", 3)
            self.outer_step_edit = self._add_labeled_line_edit(sweep_layout, "Outer Step (deg)", "10", 4)

            self.inner_start_edit = self._add_labeled_line_edit(sweep_layout, "Inner Start (deg)", "0", 5)
            self.inner_stop_edit = self._add_labeled_line_edit(sweep_layout, "Inner Stop (deg)", "170", 6)
            self.inner_step_edit = self._add_labeled_line_edit(sweep_layout, "Inner Step (deg)", "10", 7)
            self.sweep_dwell_edit = self._add_labeled_line_edit(sweep_layout, "Dwell (ms)", "500", 8)

            sweep_start_button = QtWidgets.QPushButton("Sweep Start")
            sweep_start_button.clicked.connect(self.start_sweep)
            sweep_layout.addWidget(sweep_start_button, 0, 2)

            sweep_stop_button = QtWidgets.QPushButton("Sweep Stop")
            sweep_stop_button.clicked.connect(self.stop_sweep)
            sweep_layout.addWidget(sweep_stop_button, 1, 2)

            self.status_label = QtWidgets.QLabel("Nicht verbunden")

            # Right column: plot and log with more space.
            right_panel = QtWidgets.QWidget()
            right_layout = QtWidgets.QVBoxLayout(right_panel)

            plot_group = QtWidgets.QGroupBox("Sweep Plot")
            plot_layout = QtWidgets.QVBoxLayout(plot_group)
            self.plot_widget = pg_module.PlotWidget()
            self.plot_widget.setLabel("left", "Amplitude at modulation frequency", units="dBm")
            self.plot_widget.setLabel("bottom", "Sweep step")
            self.plot_widget.showGrid(x=True, y=True, alpha=0.25)
            self.plot_curve = self.plot_widget.plot([], [], pen=pg_module.mkPen(width=2))
            plot_layout.addWidget(self.plot_widget)

            log_group = QtWidgets.QGroupBox("Log")
            log_layout = QtWidgets.QVBoxLayout(log_group)
            self.log_text = QtWidgets.QPlainTextEdit()
            self.log_text.setReadOnly(True)
            log_layout.addWidget(self.log_text)

            left_layout.addWidget(conn_group)
            left_layout.addWidget(params_group)
            left_layout.addWidget(measurement_group)
            left_layout.addWidget(sweep_group)
            left_layout.addWidget(self.status_label)
            left_layout.addStretch(1)

            right_layout.addWidget(plot_group, stretch=3)
            right_layout.addWidget(log_group, stretch=1)

            root_layout.addWidget(left_panel, stretch=1)
            root_layout.addWidget(right_panel, stretch=2)

        def _add_labeled_line_edit(self, layout, label: str, default: str, row: int):
            layout.addWidget(QtWidgets.QLabel(label), row, 0)
            edit = QtWidgets.QLineEdit(default)
            edit.setMaximumWidth(140)
            layout.addWidget(edit, row, 1)
            return edit

        def _show_error(self, title: str, message: str) -> None:
            QtWidgets.QMessageBox.critical(self, title, message)

        def _selected_paddle(self) -> str:
            return self.paddle_combo.currentText().strip()

        def _parse_decimal(self, value: str, field_name: str) -> Decimal:
            try:
                return to_decimal(value.strip())
            except Exception as exc:
                raise ValueError(f"{field_name} muss eine Zahl sein") from exc

        def _parse_int(self, value: str, field_name: str) -> int:
            try:
                return int(value.strip())
            except Exception as exc:
                raise ValueError(f"{field_name} muss eine ganze Zahl sein") from exc

        def connect_device(self) -> None:
            try:
                serial_number = self.serial_edit.text().strip()
                if not serial_number:
                    raise ValueError("Bitte Seriennummer eingeben")
                dll_dir = Path(self.dll_dir_edit.text().strip())
                self.backend = KinesisPolarizerBackend(dll_dir=dll_dir)
                description = self.backend.connect(serial_number)
                self.status_label.setText(f"Verbunden: {serial_number} | {description}")
                self._log(f"Verbunden mit {serial_number}")
                self._log(description)
            except Exception as exc:
                self.status_label.setText("Fehler")
                self._show_error("Verbindung", str(exc))
                self._log(f"Verbindungsfehler: {exc}")

        def disconnect_device(self) -> None:
            self.stop_sweep()
            try:
                self.backend.disconnect()
            finally:
                self.status_label.setText("Nicht verbunden")
                self._log("Verbindung getrennt")

        def home_selected(self) -> None:
            try:
                paddle = self._selected_paddle()
                self.backend.home(paddle)
                self._log(f"Home gesendet an {paddle}")
            except Exception as exc:
                self._show_error("Home", str(exc))
                self._log(f"Home-Fehler: {exc}")

        def move_selected(self) -> None:
            try:
                paddle = self._selected_paddle()
                position = self._parse_decimal(self.move_position_edit.text(), "Move Position")
                self.backend.move_to(position, paddle)
                self._log(f"MoveTo {format_decimal(position)} an {paddle}")
            except Exception as exc:
                self._show_error("Move To", str(exc))
                self._log(f"MoveTo-Fehler: {exc}")


        def _read_sweep_config(self) -> SweepConfig:
            outer_paddle = self.outer_paddle_combo.currentText().strip()
            inner_paddle = self.inner_paddle_combo.currentText().strip()
            if outer_paddle == inner_paddle:
                raise ValueError("Outer und Inner Paddle müssen unterschiedlich sein")

            outer_start = self._parse_decimal(self.outer_start_edit.text(), "Outer Start")
            outer_stop = self._parse_decimal(self.outer_stop_edit.text(), "Outer Stop")
            outer_step = self._parse_decimal(self.outer_step_edit.text(), "Outer Step")
            inner_start = self._parse_decimal(self.inner_start_edit.text(), "Inner Start")
            inner_stop = self._parse_decimal(self.inner_stop_edit.text(), "Inner Stop")
            inner_step = self._parse_decimal(self.inner_step_edit.text(), "Inner Step")
            dwell_ms = self._parse_int(self.sweep_dwell_edit.text(), "Dwell")
            if dwell_ms < 0:
                raise ValueError("Dwell muss >= 0 sein")

            measurement = MeasurementConfig(
                scope_resource=self.scope_resource_edit.text().strip(),
                modulation_frequency_hz=frequency_to_hz(self.mod_freq_edit.text(), self.mod_freq_unit.currentText()),
                subwindow_span_hz=frequency_to_hz(self.span_edit.text(), self.span_unit.currentText()),
                rbw_hz=frequency_to_hz(self.rbw_edit.text(), self.rbw_unit.currentText()),
                avg_count=int(float(self.avg_count_edit.text())),
                dwell_s=float(self.dwell_s_edit.text()),
                use_mock=self.use_mock_measurement.isChecked(),
            )
            return SweepConfig(
                outer_paddle_name=outer_paddle,
                inner_paddle_name=inner_paddle,
                outer_start=outer_start,
                outer_stop=outer_stop,
                outer_step=outer_step,
                inner_start=inner_start,
                inner_stop=inner_stop,
                inner_step=inner_step,
                dwell_ms=dwell_ms,
                measurement=measurement,
            )

        def start_sweep(self) -> None:
            if self.sweep_thread and self.sweep_thread.is_alive():
                return
            try:
                cfg = self._read_sweep_config()
                if not self.backend.is_connected:
                    raise RuntimeError("Bitte zuerst verbinden")
                self.sweep_stop_event.clear()
                self.sweep_x.clear()
                self.sweep_y.clear()
                self.plot_curve.setData([], [])
                self.sweep_thread = threading.Thread(target=self._run_sweep, args=(cfg,), daemon=True)
                self.sweep_thread.start()
                self._log(
                    f"Sweep gestartet: {cfg.outer_paddle_name}/{cfg.inner_paddle_name} "
                    f"{format_decimal(cfg.outer_start)}->{format_decimal(cfg.outer_stop)} x "
                    f"{format_decimal(cfg.inner_start)}->{format_decimal(cfg.inner_stop)} | "
                    f"f_mod={format_decimal(Decimal(str(cfg.measurement.modulation_frequency_hz)))} Hz"
                )
            except Exception as exc:
                self._show_error("Sweep", str(exc))
                self._log(f"Sweep-Fehler: {exc}")

        def stop_sweep(self) -> None:
            self.sweep_stop_event.set()
            if self.sweep_thread and self.sweep_thread.is_alive():
                self.sweep_thread.join(timeout=0.8)
            self.sweep_thread = None

        def _run_sweep(self, cfg: SweepConfig) -> None:
            measurement_client: MeasurementClient = MockMeasurementClient() if cfg.measurement.use_mock else TektronixVisaClient()
            try:
                measurement_client.connect(cfg.measurement)
                measurement_client.configure_scope_window(
                    cfg.measurement.modulation_frequency_hz,
                    cfg.measurement.subwindow_span_hz,
                    cfg.measurement.rbw_hz,
                    cfg.measurement.avg_count,
                )

                pairs = generate_nested_sweep_positions(
                    cfg.outer_start, cfg.outer_stop, cfg.outer_step,
                    cfg.inner_start, cfg.inner_stop, cfg.inner_step,
                )
                for idx, (outer_pos, inner_pos) in enumerate(pairs):
                    if self.sweep_stop_event.is_set():
                        break
                    self.backend.move_to(outer_pos, cfg.outer_paddle_name)
                    if self.sweep_stop_event.is_set():
                        break
                    self.backend.move_to(inner_pos, cfg.inner_paddle_name)
                    measurement_client.acquire_window(cfg.measurement.dwell_s)
                    amplitude_dbm = measurement_client.read_amplitude_at_hz(cfg.measurement.modulation_frequency_hz)
                    point = MeasurementPoint(idx, outer_pos, inner_pos, amplitude_dbm)
                    self.events.put(("measurement_point", point))
                    self.events.put(("log", f"{cfg.outer_paddle_name}={format_decimal(outer_pos)} | {cfg.inner_paddle_name}={format_decimal(inner_pos)} | {amplitude_dbm:.2f} dBm"))
                    if cfg.dwell_ms > 0:
                        time.sleep(cfg.dwell_ms / 1000.0)
                self.events.put(("log", "Sweep beendet"))
            except Exception as exc:
                self.events.put(("error", f"Sweep Fehler: {exc}"))
            finally:
                try:
                    measurement_client.disconnect()
                except Exception:
                    pass

        def _poll_events(self) -> None:
            while True:
                try:
                    kind, payload = self.events.get_nowait()
                except queue.Empty:
                    break

                if kind == "log":
                    self._log(str(payload))
                elif kind == "error":
                    self._log(str(payload))
                    self.status_label.setText("Fehler")
                elif kind == "measurement_point":
                    point = payload
                    if isinstance(point, MeasurementPoint):
                        self.sweep_x.append(point.index)
                        self.sweep_y.append(point.amplitude_dbm)
                        self.plot_curve.setData(self.sweep_x, self.sweep_y)
                        self.status_label.setText(
                            f"Step {point.index + 1} | {point.outer_position} / {point.inner_position} | {point.amplitude_dbm:.2f} dBm"
                        )

        def _log(self, text: str) -> None:
            timestamp = time.strftime("%H:%M:%S")
            self.log_text.appendPlainText(f"[{timestamp}] {text}")

        def closeEvent(self, event) -> None:
            self.disconnect_device()
            super().closeEvent(event)

    app = QtWidgets.QApplication([])
    window = MainWindow()
    window.show()
    app.exec_()


def main() -> None:
    run_gui()


if __name__ == "__main__":
    main()
