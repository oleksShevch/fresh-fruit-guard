import asyncio
import json
import time
from typing import List, Optional
from contextlib import asynccontextmanager

import numpy as np
import paho.mqtt.client as mqtt
import uvicorn
from fastapi import FastAPI, Depends, Query
from fastapi.responses import FileResponse
from sqlalchemy import Column, Integer, Float, String, select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy.orm import sessionmaker, declarative_base

DB_URL_READINGS = "sqlite+aiosqlite:///./fruit_data.db"
DB_URL_SPECS = "sqlite+aiosqlite:///./fruits_specs.db"

BROKER = "broker.hivemq.com"
PORT = 1883
TOPIC_SENSOR = "fruit/sensor"
TOPIC_CONTROL = "fruit/control"

Base = declarative_base()

class Reading(Base):
    __tablename__ = "readings"
    id = Column(Integer, primary_key=True, index=True)
    timestamp = Column(Float, nullable=False)
    value = Column(Float, nullable=False)
    fruit_type = Column(String, default="unknown")

class FruitSpec(Base):
    __tablename__ = "fruit_specs"
    name = Column(String, primary_key=True)
    base_growth_rate = Column(Float)
    volatility = Column(Float)
    max_limit = Column(Integer)

engine_readings = create_async_engine(DB_URL_READINGS, echo=False)
AsyncSessionReadings = async_sessionmaker(bind=engine_readings, class_=AsyncSession, expire_on_commit=False)

engine_specs = create_async_engine(DB_URL_SPECS, echo=False)
AsyncSessionSpecs = async_sessionmaker(bind=engine_specs, class_=AsyncSession, expire_on_commit=False)

mqtt_loop: Optional[asyncio.AbstractEventLoop] = None


async def get_db():
    async with AsyncSessionReadings() as session:
        yield session

async def get_fruit_spec(fruit_name: str):
    try:
        async with AsyncSessionSpecs() as session:
            result = await session.execute(
                select(FruitSpec).where(FruitSpec.name == fruit_name.lower())
            )
            fruit = result.scalar_one_or_none()

            if fruit:
                return {"max_limit": fruit.max_limit, "name": fruit.name}
    except Exception as e:
        print(f"Error reading specs DB: {e}")

    return {"max_limit": 500, "name": "unknown"}


async def get_all_fruits_list():
    try:
        async with AsyncSessionSpecs() as session:
            result = await session.execute(select(FruitSpec.name))
            names = result.scalars().all()
            return names
    except Exception as e:
        print(f"Error reading fruits list: {e}")
        return []


def calculate_status(value: float, max_limit: int):
    ratio = value / max_limit
    if ratio < 0.4:
        return "Свіжі", "green"
    elif ratio < 0.75:
        return "Дозрівають", "yellow"
    elif ratio < 0.95:
        return "Стиглі", "red"
    else:
        return "Перезрілі", "red"


def format_prediction(minutes: float) -> str:
    if minutes <= 0: return "зараз"
    if minutes < 60:
        return f"~{int(minutes)} хв"
    elif minutes < 1440:
        hours = round(minutes / 60, 1)
        return f"~{hours} год"
    else:
        days = round(minutes / 1440, 1)
        return f"~{days} дн."


def calculate_trend_linear_regression(readings: List[Reading]) -> float:
    if len(readings) < 3: return 0.0
    chronological_data = readings[::-1]
    timestamps = np.array([r.timestamp for r in chronological_data])
    values = np.array([r.value for r in chronological_data])
    x = timestamps - timestamps[0]
    y = values
    slope, intercept = np.polyfit(x, y, 1)
    return slope


# --- MQTT ---
async def save_reading_async(timestamp: float, value: float, sensor_fruit_type: str, client: mqtt.Client):
    async with AsyncSessionReadings() as session:
        try:
            new_reading = Reading(timestamp=timestamp, value=value, fruit_type=sensor_fruit_type)
            session.add(new_reading)
            await session.commit()

            spec = await get_fruit_spec(sensor_fruit_type)
            status, color = calculate_status(value, spec["max_limit"])
            client.publish(TOPIC_CONTROL, color)
        except Exception as e:
            print(f"Error saving to DB: {e}")


def on_message(client, userdata, msg):
    global mqtt_loop
    try:
        payload = json.loads(msg.payload.decode())
        value = payload.get("value")
        timestamp = payload.get("timestamp", time.time())
        fruit_type = payload.get("fruit_type", "unknown")
        if mqtt_loop and mqtt_loop.is_running():
            asyncio.run_coroutine_threadsafe(save_reading_async(timestamp, value, fruit_type, client), mqtt_loop)
    except Exception as e:
        print(f"[MQTT] Error: {e}")


def on_connect(client, userdata, flags, rc):
    if rc == 0: client.subscribe(TOPIC_SENSOR)


def start_mqtt_client():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(BROKER, PORT, 60)
    client.loop_start()
    return client


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine_readings.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    global mqtt_loop
    mqtt_loop = asyncio.get_running_loop()
    start_mqtt_client()

    yield

app = FastAPI(title="Fresh Fruit Guard Backend", lifespan=lifespan)

@app.get("/")
async def read_root():
    return FileResponse("index.html")


@app.get("/api/fruits")
async def get_fruits():
    return await get_all_fruits_list()


@app.get("/api/history")
async def get_history(
        period: str = Query("24h"),
        db: AsyncSession = Depends(get_db)
):
    now = time.time()
    start_time = now - (24 * 3600)
    if period == "48h":
        start_time = now - (48 * 3600)
    elif period == "1w":
        start_time = now - (7 * 24 * 3600)

    result = await db.execute(
        select(Reading)
        .where(Reading.timestamp >= start_time)
        .order_by(Reading.timestamp.asc())
    )
    return result.scalars().all()


@app.get("/api/current")
async def get_current_status(
        fruit: Optional[str] = Query(None),
        db: AsyncSession = Depends(get_db)
):
    result = await db.execute(select(Reading).order_by(Reading.timestamp.desc()).limit(20))
    readings = result.scalars().all()

    if not readings:
        return {"status": "No data", "value": 0, "fruit_type": "none", "prediction_text": "Немає даних"}

    current = readings[0]
    active_fruit_type = fruit if fruit else current.fruit_type

    spec = await get_fruit_spec(active_fruit_type)
    max_limit = spec["max_limit"]

    status, color = calculate_status(current.value, max_limit)
    ratio = current.value / max_limit

    prediction_text = "Аналіз тренду..."
    prediction_minutes = 0

    if len(readings) >= 5:
        slope_per_sec = calculate_trend_linear_regression(readings)
        rate_per_min = slope_per_sec * 60

        if rate_per_min > 0.05:
            target_value = max_limit
            target_label = "псування"

            if ratio < 0.75:
                target_value = max_limit * 0.75
                target_label = "оптимальної стиглості"
            elif ratio < 0.95:
                target_value = max_limit * 0.95
                target_label = "псування (терміново спожити!)"
            else:
                prediction_text = "Вже перезрілі"
                return {
                    "value": current.value, "status": status, "led_color": color,
                    "timestamp": current.timestamp, "prediction_minutes": 0,
                    "prediction_text": prediction_text, "fruit_type": active_fruit_type,
                    "sensor_fruit_type": current.fruit_type, "max_limit": max_limit
                }

            remaining_val = target_value - current.value
            if remaining_val > 0:
                prediction_minutes = remaining_val / rate_per_min
                prediction_text = f"До {target_label} {format_prediction(prediction_minutes)}"
            else:
                prediction_text = f"Фаза {target_label} настала"

        elif rate_per_min < -0.05:
            prediction_text = "Рівень газу знижується"
        else:
            prediction_text = "Стабільний стан"
    else:
        prediction_text = "Збір даних..."

    return {
        "value": current.value,
        "status": status,
        "led_color": color,
        "timestamp": current.timestamp,
        "prediction_minutes": round(prediction_minutes, 1),
        "prediction_text": prediction_text,
        "fruit_type": active_fruit_type,
        "sensor_fruit_type": current.fruit_type,
        "max_limit": max_limit
    }


if __name__ == "__main__":
    uvicorn.run("server:app", host="0.0.0.0", port=8000, reload=True)