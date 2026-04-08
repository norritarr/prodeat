import asyncio
import sqlite3
import time
import random
import json
import logging
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import RedirectResponse
import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")


# БД
class Database:
    def __init__(self, db_path="acs_climate.db"):
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("""CREATE TABLE IF NOT EXISTS history (
            ts TEXT, temperature REAL, humidity REAL, pid_output REAL,
            heater INT, cooler INT, fan INT
        )""")
        self.conn.commit()

    def log(self, ts, temp, hum, pid_out, h, c, f):
        self.conn.execute(
            "INSERT INTO history VALUES (?, ?, ?, ?, ?, ?, ?)",
            (ts, temp, hum, pid_out, h, c, f)
        )
        self.conn.commit()

db = Database()

# Общее состояние
class SharedState:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.temperature = 20.0
        self.humidity = 50.0
        self.pid_output = 0.0
        self.heater = 0
        self.cooler = 0
        self.fan = 0
        self.clients = []

state = SharedState()

# Пид
class PIDController:
    def __init__(self, kp, ki, kd, setpoint, out_min=0, out_max=100):
        self.kp, self.ki, self.kd = kp, ki, kd
        self.setpoint = setpoint
        self.out_min, self.out_max = out_min, out_max
        self._integral = 0.0
        self._prev_error = 0.0

    def compute(self, measured, dt):
        if dt <= 0: return self.out_min
        error = self.setpoint - measured
        self._integral += error * dt
        derivative = (error - self._prev_error) / dt
        output = self.kp * error + self.ki * self._integral + self.kd * derivative
        output = max(self.out_min, min(self.out_max, output))
        self._prev_error = error
        return output

# Фоновые задачи
async def sensor_simulator():
    # имитация датчиков
    t, h = 20.0, 50.0
    while True:
        # Инерция + случайные возмущения
        t += random.uniform(-0.4, 0.6)
        h += random.uniform(-0.8, 0.8)
        t = max(15.0, min(30.0, t))
        h = max(30.0, min(80.0, h))

        async with state.lock:
            state.temperature = round(t, 2)
            state.humidity = round(h, 2)
        await asyncio.sleep(1.0)

async def control_loop():
    # чтение входов, ПИД, формирование выходов, запись в историь
    pid = PIDController(kp=2.0, ki=0.1, kd=0.5, setpoint=22.0, out_min=0, out_max=100)
    last_t = time.time()

    while True:
        dt = time.time() - last_t
        last_t = time.time()

        async with state.lock:
            temp = state.temperature

        output = pid.compute(temp, dt)

        # защита от частого включения
        heater = 1 if output > 30 else 0
        cooler = 1 if output < 20 else 0
        fan = 1 if abs(temp - 22.0) > 3.0 else 0

        async with state.lock:
            state.pid_output = round(output, 1)
            state.heater = heater
            state.cooler = cooler
            state.fan = fan

        # ассинхронная запись в историю
        ts = time.strftime("%H:%M:%S")
        await asyncio.to_thread(
            db.log, ts, temp, state.humidity, output, heater, cooler, fan
        )
        logging.info(f"T={temp}°C | PID={output:.1f}% | H:{heater} C:{cooler} F:{fan}")
        await asyncio.sleep(1.0)

async def ws_broadcaster():
    # отправка данных на панель управления
    while True:
        async with state.lock:
            payload = {
                "ts": time.strftime("%H:%M:%S"),
                "t": state.temperature, "h": state.humidity, "pid": state.pid_output,
                "heater": state.heater, "cooler": state.cooler, "fan": state.fan
            }
        msg = json.dumps(payload)
        # Отправка всем активным сессиям
        for ws in state.clients[:]:
            try:
                await ws.send_text(msg)
            except Exception:
                state.clients.remove(ws)
        await asyncio.sleep(1.0)

# веб сервер
app = FastAPI(title="ACS ClimateControl (Mono)")
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def root():
    return RedirectResponse(url="/static/index.html")

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    state.clients.append(ws)
    try:
        while True:
            await ws.receive_text()  # Держим соединение
    except WebSocketDisconnect:
        state.clients.remove(ws)

@app.on_event("startup")
async def startup():
    asyncio.create_task(sensor_simulator())
    asyncio.create_task(control_loop())
    asyncio.create_task(ws_broadcaster())
    logging.info("Климат-контроль активирован. Откройте http://localhost:8000")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")