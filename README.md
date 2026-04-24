# MPC220/MPC320 Kinesis GUI Controller

PyQt5 GUI with pyqtgraph to control a Thorlabs MPC220/MPC320 directly via the Kinesis DLLs.

## Features

- Connect/disconnect by serial number via Kinesis
- Select paddle 1..3 in the GUI
- Home the selected paddle
- Move to a position using the Kinesis `MoveTo` API
- Measure scope amplitude at a fixed modulation frequency while sweeping paddles
- 2-fach verschachtelter Sweep über zwei Paddles mit Live-`pyqtgraph`-Plot
- TX/RX-style event log for actions and sweep steps

## Notes about Kinesis

- The app loads these assemblies from `C:\Program Files\Thorlabs\Kinesis` by default:
  - `Thorlabs.MotionControl.DeviceManagerCLI.dll`
  - `Thorlabs.MotionControl.GenericMotorCLI.dll`
  - `Thorlabs.MotionControl.PolarizerCLI.dll`
- The backend follows the Thorlabs sample flow:
  - `DeviceManagerCLI.BuildDeviceList()`
  - `Polarizer.CreatePolarizer(serial_no)`
  - `Connect(serial_no)`
  - `WaitForSettingsInitialized(10000)`
  - `StartPolling(250)`
  - `EnableDevice()`
- Move positions are entered as decimal values in degrees.
- The sweep runs in this order: outer paddle first, then inner paddle across its full range, then outer paddle advances.
- Example: `Paddle1=0`, `Paddle2=1..3`, then `Paddle1=1`, `Paddle2=1..3`, etc.

## Measurement / Scope

- Enter the AWG and scope VISA resources in the GUI.
- Set a fixed modulation frequency, for example `1 MHz`.
- During every paddle sweep step, the app configures the scope window around that fixed frequency and records the amplitude at that frequency.
- `Mock measurement mode` can be used without real VISA hardware for testing the sweep logic and plot flow.

## Install

```powershell
python -m pip install -r requirements.txt
```

## Run

```powershell
python main.py
```

## Quick self-test (no hardware)

```powershell
python tests\selftest.py
```

