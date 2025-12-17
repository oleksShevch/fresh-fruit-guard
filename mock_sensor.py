import json
import time
import random
import argparse
import sys
import paho.mqtt.client as mqtt
from sqlalchemy import Column, Float, String, Integer, create_engine, select
from sqlalchemy.orm import declarative_base, sessionmaker

BROKER = "broker.hivemq.com"
PORT = 1883
TOPIC_SENSOR = "fruit/sensor"
TOPIC_CONTROL = "fruit/control"
DB_URL_SPECS = "sqlite:///./fruits_specs.db"

Base = declarative_base()
class FruitSpec(Base):
    __tablename__ = "fruit_specs"
    name = Column(String, primary_key=True)
    base_growth_rate = Column(Float)
    volatility = Column(Float)
    max_limit = Column(Integer)


engine = create_engine(DB_URL_SPECS, echo=False)
SessionLocal = sessionmaker(bind=engine)


def init_fruit_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)

    session = SessionLocal()

    # Формула для rate: Target / (Days * 24 * 3600 / 5)
    default_data = [
        FruitSpec(name='банани', base_growth_rate=0.025, volatility=3.0, max_limit=900),
        FruitSpec(name='авокадо', base_growth_rate=0.022, volatility=3.5, max_limit=900),
        FruitSpec(name='яблука', base_growth_rate=0.015, volatility=2.5, max_limit=900),
        FruitSpec(name='груші', base_growth_rate=0.014, volatility=2.0, max_limit=850),
        FruitSpec(name='персики', base_growth_rate=0.018, volatility=2.0, max_limit=800),
        FruitSpec(name='ківі', base_growth_rate=0.012, volatility=2.5, max_limit=800),
        FruitSpec(name='хурма', base_growth_rate=0.010, volatility=2.0, max_limit=800),

        # майже не виділяють етилен
        FruitSpec(name='полуниці', base_growth_rate=0.005, volatility=5.0, max_limit=600),
        FruitSpec(name='апельсини', base_growth_rate=0.002, volatility=1.0, max_limit=500),
        FruitSpec(name='мандарини', base_growth_rate=0.002, volatility=1.0, max_limit=500)
    ]

    session.add_all(default_data)
    session.commit()
    session.close()


def get_fruit_profile(fruit_name):
    with SessionLocal() as session:
        spec = session.execute(
            select(FruitSpec)
            .where(FruitSpec.name == fruit_name.lower())
        ).scalar_one_or_none()
        if spec:
            return {
                "name": spec.name,
                "base_growth_rate": spec.base_growth_rate,
                "volatility": spec.volatility,
                "max_limit": spec.max_limit
            }
        return None

def list_available_fruits():
    with SessionLocal() as session:
        specs = session.query(FruitSpec.name).all()
        return [s[0] for s in specs]

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"Connected to MQTT Broker: {BROKER}")
        client.subscribe(TOPIC_CONTROL)
    else:
        print(f"Failed to connect, return code {rc}")

def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode()
        print(f" -> LED CONTROL: {payload}")
    except Exception as e:
        print(f"Error: {e}")

# --- СИМУЛЯЦІЯ ---
def run_simulation(fruit_name, profile, speed_multiplier, client):
    name = profile['name']
    base_rate = profile['base_growth_rate']
    volatility = profile['volatility']
    max_limit = profile['max_limit']

    print(base_rate, speed_multiplier)
    
    print(f"\n--- ЗАПУСК СИМУЛЯЦІЇ: {name.upper()} ---")
    print(f"Базова швидкість (реальна): {base_rate} ppm/5сек")
    print(f"Множник часу: x{speed_multiplier}")
    print(f"Ефективний приріст: {(base_rate * speed_multiplier)} ppm/ітерацію")
    
    current_value = 50.0

    sleep_denormalized = 30.0 / speed_multiplier * 100
    sleep_time = sleep_denormalized if sleep_denormalized < 30 else 30
    
    while True:
        # 1. Розрахунок приросту з урахуванням прискорення часу
        # base_rate - скільки додається за 5 сек реального часу.
        # speed_multiplier - прискорення часу (для тестів)
        
        random_fluctuation = random.uniform(0.9, 1.1) # 10% біологічна варіативність
        increment = base_rate * speed_multiplier * random_fluctuation
        
        current_value += increment

        # 2. Додавання шуму датчика (не залежить від прискорення часу, це характеристика сенсора)
        sensor_noise = random.uniform(-volatility, volatility)
        reported_value = current_value + sensor_noise

        if reported_value < 0: reported_value = 0
        
        # 3. Перевірка на перезрівання
        if reported_value > max_limit:
            print(f"\n--- {name.upper()} перезрів ({reported_value:.1f}). Заміна партії... ---")
            current_value = 50.0
            time.sleep(2)
            continue

        payload = json.dumps({
            "value": round(reported_value, 2),
            "timestamp": time.time(),
            "fruit_type": name
        })
        
        client.publish(TOPIC_SENSOR, payload)
        print(f"Send: {reported_value:.2f} ppm | Real: {current_value:.2f}")

        time.sleep(sleep_time)

if __name__ == "__main__":
    init_fruit_db()

    parser = argparse.ArgumentParser(description='IoT Fruit Sensor Emulator')
    parser.add_argument('fruit', nargs='?', help='Назва фрукта (напр. банани)')
    parser.add_argument('--speed', type=float, default=1.0, help='Множник швидкості часу (1 = реальний час, 100 = швидко)')
    
    args = parser.parse_args()
    available = list_available_fruits()

    if not args.fruit:
        print("Помилка: Не вказано фрукт.")
        print(f"Доступні: {', '.join(available)}")
        print("\nПриклад (реальний час): python mock_sensor.py яблука")
        print("Приклад (швидкий тест):   python mock_sensor.py яблука --speed 500")
        sys.exit(1)

    if args.fruit.lower() not in available:
        print(f"Помилка: Фрукт '{args.fruit}' не знайдено.")
        sys.exit(1)

    profile = get_fruit_profile(args.fruit)

    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    
    try:
        client.connect(BROKER, PORT, 60)
        client.loop_start()
        run_simulation(args.fruit, profile, args.speed, client)
    except KeyboardInterrupt:
        client.loop_stop()
        client.disconnect()
        print("\nSimulation stopped.")
