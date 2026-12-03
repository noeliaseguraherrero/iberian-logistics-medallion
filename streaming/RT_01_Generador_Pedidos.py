# Fabric notebook RT_01_Generador_Pedidos (PySpark/Python)
# Celda 1 (parámetros)
# Parámetros de la simulación (la canalización programada los puede sobrescribir)
DURATION_SECONDS  = 300    # cuánto tiempo se generan pedidos
EVENTS_PER_SECOND = 4      # ritmo medio de pedidos por segundo

# Celda 2
# =========================================================================
# RT-01: GENERADOR DE PEDIDOS EN TIEMPO REAL -> EVENTSTREAM
# Simula la web de Iberian Cloud Logistics enviando pedidos en continuo.
# Cada evento tiene el mismo esquema que raw_orders_shipments y una proporción
# de errores parecida (cantidades y precios negativos, clientes nulos o
# inexistentes, estados sin normalizar y duplicados), para que la capa Silver
# en streaming aplique las mismas reglas que el batch.
# La cadena de conexión no se escribe en el código: se pide a la API de Fabric.
# =========================================================================
import json, random, time, uuid, hmac, hashlib, base64, urllib.parse
from datetime import datetime, timezone
import requests
import sempy.fabric as fabric

EVENTSTREAM_NAME = "iberian_orders_eventstream"
SOURCE_NAME      = "orders_generator_source"

# 1. Conexión del endpoint personalizado del Eventstream (API REST de Fabric)
client = fabric.FabricRestClient()
ws_id = fabric.get_workspace_id()
es_id = [i for i in client.get(f"v1/workspaces/{ws_id}/eventstreams").json()["value"]
         if i["displayName"] == EVENTSTREAM_NAME][0]["id"]
topology = client.get(f"v1/workspaces/{ws_id}/eventstreams/{es_id}/topology").json()
src_id = [s for s in topology["sources"] if s["name"] == SOURCE_NAME][0]["id"]
conn = client.get(f"v1/workspaces/{ws_id}/eventstreams/{es_id}/sources/{src_id}/connection").json()
conn_str = conn["accessKeys"]["primaryConnectionString"]
parts = dict(p.split("=", 1) for p in conn_str.strip(";").split(";"))
namespace = parts["Endpoint"].replace("sb://", "").strip("/")
entity = parts.get("EntityPath") or conn["eventHubName"]

def sas_token(ttl=3600):
    """Token SAS de Event Hubs firmado con la clave del endpoint (válido 1 hora)."""
    uri = urllib.parse.quote_plus(f"https://{namespace}/{entity}")
    expiry = str(int(time.time()) + ttl)
    sig = base64.b64encode(hmac.new(parts["SharedAccessKey"].encode(), f"{uri}\n{expiry}".encode(),
                                    hashlib.sha256).digest())
    return (f"SharedAccessSignature sr={uri}&sig={urllib.parse.quote_plus(sig)}"
            f"&se={expiry}&skn={parts['SharedAccessKeyName']}")

def send_batch(events):
    """Envía un lote de eventos por HTTPS (API REST de Event Hubs, formato batch JSON)."""
    body = [{"Body": json.dumps(e, ensure_ascii=False)} for e in events]
    r = requests.post(f"https://{namespace}/{entity}/messages?timeout=60&api-version=2014-01",
                      headers={"Authorization": token,
                               "Content-Type": "application/vnd.microsoft.servicebus.json"},
                      data=json.dumps(body, ensure_ascii=False).encode("utf-8"), timeout=30)
    r.raise_for_status()

# 2. Catálogos del negocio (los mismos que el generador batch del enunciado)
categories = ["Electrónica", "Hogar", "Moda", "Deportes", "Alimentación"]
carriers   = ["ExpressIberia", "TransNorte", "EcoLogix", "RápidoSur"]
# Cada transportista tiene su propio perfil de retrasos (días respecto a lo prometido),
# para que el semáforo SLA del panel distinga a los buenos de los malos:
# ExpressIberia ~73 % a tiempo (el mejor), RápidoSur ~67 %, EcoLogix ~62 % y TransNorte ~57 % (el peor, como en la P2)
delay_profile = {
    "ExpressIberia": [-1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2],
    "RápidoSur":     [-1, 0, 0, 0, 1, 2],
    "EcoLogix":      [-1, 0, 0, 0, 0, 1, 2, 4],
    "TransNorte":    [-1, 0, 0, 0, 1, 2, 4],
}
statuses   = ["DELIVERED", "IN_TRANSIT", "CANCELLED", "RETURNED", "delivered "]
# Clientes: los 150 del alta + 10 inexistentes (CUST-0151 a CUST-0160), igual que en el batch
customer_ids = [f"CUST-{i:04d}" for i in range(1, 161)]

def new_order():
    now = datetime.now(timezone.utc)
    promised = random.choice([1, 2, 3, 5])
    carrier = random.choice(carriers)
    actual = max(1, promised + random.choice(delay_profile[carrier]))
    e = {
        "order_id": f"RT-{now:%Y%m%d}-{uuid.uuid4().hex[:10].upper()}",
        "customer_id": random.choice(customer_ids),
        "order_date": now.strftime("%Y-%m-%d"),
        "product_category": random.choice(categories),
        "quantity": random.randint(1, 10),
        "unit_price": round(random.uniform(15.0, 450.0), 2),
        "shipping_cost": round(random.uniform(3.5, 25.0), 2),
        "carrier": carrier,
        "delivery_status": random.choice(statuses),
        "promised_delivery_days": promised,
        "actual_delivery_days": actual,
        "event_time": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "source": "web_orders_rt",
    }
    # Errores con la misma frecuencia que el batch (1/20, 1/25, 1/30, 1/40)
    if random.random() < 1 / 20: e["quantity"] = -3
    if random.random() < 1 / 25: e["unit_price"] = -99.99
    if random.random() < 1 / 30: e["customer_id"] = None
    if random.random() < 1 / 40: e["actual_delivery_days"] = None
    return e

# 3. Bucle de envío: un lote por segundo durante DURATION_SECONDS
random.seed()
token = sas_token()
sent = dup = 0
t_end = time.time() + DURATION_SECONDS
print(f"Enviando pedidos a {EVENTSTREAM_NAME} durante {DURATION_SECONDS} s (~{EVENTS_PER_SECOND}/s)...")
while time.time() < t_end:
    t0 = time.time()
    batch = [new_order() for _ in range(max(1, int(random.gauss(EVENTS_PER_SECOND, 1))))]
    if random.random() < 1 / 15 and batch:   # reenvío duplicado (reintento de la web)
        batch.append(dict(batch[0])); dup += 1
    send_batch(batch)
    sent += len(batch)
    if sent % 200 < len(batch):
        print(f"{datetime.now():%H:%M:%S}  eventos enviados: {sent}")
    time.sleep(max(0, 1 - (time.time() - t0)))

print(f"Fin de la simulación: {sent} eventos enviados ({dup} duplicados a propósito).")
