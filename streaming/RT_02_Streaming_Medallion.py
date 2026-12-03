# Fabric notebook RT_02_Streaming_Medallion (PySpark), con el Lakehouse iberian_logistics_lh y el entorno iberian_env_runtime13
# Celda 1 (parámetros)
# Parámetros (la canalización programada los puede sobrescribir)
RUN_MODE    = "availableNow"   # "availableNow": procesa lo pendiente y termina (producción programada)
                               # "continuous": micro-lotes cada TRIGGER_SECONDS durante RUN_SECONDS (demo en directo)
TRIGGER_SECONDS = 20
RUN_SECONDS     = 300

# Celda 2
# =========================================================================
# RT-02: STRUCTURED STREAMING BRONZE -> SILVER -> GOLD (PySpark)
# Bronze : dbo.bronze_orders_stream (lo escribe el Eventstream en el Lakehouse)
# Silver : dbo.silver_orders_stream (mismas reglas que SilverRules del Ejercicio 3)
#          dbo.silver_orders_stream_rejects (cuarentena con el motivo del descarte)
# Gold   : dbo.gold_rt_sales_minute, dbo.gold_rt_carrier_sla, dbo.gold_rt_kpis
# Cada micro-lote se procesa con foreachBatch y MERGE en Delta, así que es
# idempotente: si el lote se reintenta no se duplican pedidos.
# =========================================================================
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

T_BRONZE  = "dbo.bronze_orders_stream"
T_SILVER  = "dbo.silver_orders_stream"
T_REJECTS = "dbo.silver_orders_stream_rejects"
T_CUST    = "dbo.silver_customers"            # clientes válidos de la capa Silver batch
T_G_SALES = "dbo.gold_rt_sales_minute"
T_G_SLA   = "dbo.gold_rt_carrier_sla"
T_G_KPIS  = "dbo.gold_rt_kpis"
CHECKPOINT = "Files/checkpoints/rt_silver_orders"

def blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")

def canonical(c):
    """Mayúsculas, sin espacios ni tildes (equivale a SilverRules.canonical)."""
    return F.translate(F.upper(F.trim(F.col(c))), "ÁÉÍÓÚÜÑ", "AEIOUUN")

def to_silver(df):
    """Reglas de la capa Silver del Ejercicio 3 aplicadas a cada micro-lote."""
    qty, price = F.col("quantity").cast("long"), F.col("unit_price").cast("double")
    promised = F.coalesce(F.col("promised_delivery_days").cast("int"), F.lit(0))
    actual = F.coalesce(F.col("actual_delivery_days").cast("int"), promised)   # imputación
    return (df
        .withColumn("reject_reason",
            F.when(blank("order_id"), "order_id nulo")
             .when(blank("customer_id"), "customer_id nulo")
             .when(qty.isNull() | (qty <= 0), "quantity <= 0")
             .when(price.isNull() | (price <= 0), "unit_price <= 0"))
        .withColumn("order_id", F.trim("order_id"))
        .withColumn("customer_id", F.trim("customer_id"))
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("product_category", F.trim("product_category"))
        .withColumn("quantity", qty.cast("int"))
        .withColumn("unit_price", F.round(price, 2))
        .withColumn("shipping_cost", F.round(F.coalesce(F.col("shipping_cost").cast("double"), F.lit(0.0)), 2))
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("total_order_value", F.round(F.col("gross_amount") + F.col("shipping_cost"), 2))
        .withColumn("carrier", F.trim("carrier"))
        .withColumn("delivery_status", F.when(blank("delivery_status"), "UNKNOWN").otherwise(canonical("delivery_status")))
        .withColumn("promised_delivery_days", promised)
        .withColumn("actual_delivery_days", actual)
        .withColumn("delay_days", F.greatest(F.lit(0), actual - promised))
        .withColumn("is_on_time", actual <= promised)
        .withColumn("processed_at", F.current_timestamp()))

SILVER_COLS = ["order_id", "customer_id", "order_date", "event_time", "product_category", "quantity",
               "unit_price", "shipping_cost", "gross_amount", "total_order_value", "carrier",
               "delivery_status", "promised_delivery_days", "actual_delivery_days", "delay_days",
               "is_on_time", "processed_at"]

def merge_insert(df, table, keys):
    """Inserta solo las filas nuevas (MERGE por clave): idempotente ante reintentos."""
    if not spark.catalog.tableExists(table):
        df.limit(0).write.format("delta").saveAsTable(table)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    DeltaTable.forName(spark, table).alias("t").merge(df.alias("s"), cond).whenNotMatchedInsertAll().execute()

def build_gold():
    """Recalcula los 3 datamarts en tiempo real a partir de Silver (pocos miles de filas)."""
    s = spark.table(T_SILVER).join(spark.table(T_CUST).select("customer_id", "city", "segment"), "customer_id")
    billable = s.filter(F.col("delivery_status") != "CANCELLED")
    sales = (billable.groupBy(F.date_trunc("minute", "event_time").alias("event_minute"), "city", "product_category")
             .agg(F.countDistinct("order_id").alias("total_orders"), F.sum("quantity").alias("total_units_sold"),
                  F.round(F.sum("total_order_value"), 2).alias("total_billed_amount")))
    delivered = s.filter(F.col("delivery_status") == "DELIVERED")
    sla = (s.groupBy("carrier").agg(F.count("*").alias("total_shipments"))
           .join(delivered.groupBy("carrier").agg(
                 F.count("*").alias("delivered_shipments"),
                 F.round(100 * F.avg(F.col("is_on_time").cast("int")), 2).alias("sla_on_time_pct"),
                 F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
                 F.round(F.avg("shipping_cost"), 2).alias("avg_shipping_cost")), "carrier", "left"))
    n_ok = s.count()
    n_rej = spark.table(T_REJECTS).count() if spark.catalog.tableExists(T_REJECTS) else 0
    kpis = (billable.agg(F.countDistinct("order_id").alias("billable_orders"),
                         F.round(F.sum("total_order_value"), 2).alias("total_billed_amount"),
                         F.max("event_time").alias("last_event_time"))
            .withColumn("avg_order_ticket", F.round(F.col("total_billed_amount") / F.col("billable_orders"), 2))
            .withColumn("silver_orders", F.lit(n_ok))
            .withColumn("rejected_events", F.lit(n_rej))
            .withColumn("rejected_pct", F.round(F.lit(100.0 * n_rej / max(1, n_ok + n_rej)), 2))
            .withColumn("refreshed_at", F.current_timestamp()))
    for df, t in [(sales, T_G_SALES), (sla, T_G_SLA), (kpis, T_G_KPIS)]:
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(t)

def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    rows = to_silver(batch_df).cache()
    customers = spark.table(T_CUST).select("customer_id")
    valid = rows.filter(F.col("reject_reason").isNull())
    # Duplicados: un solo registro por order_id (el primero que llega)
    w = Window.partitionBy("order_id").orderBy("event_time")
    valid = valid.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    # Integridad referencial: cliente existente en silver_customers (como el joinWith del Ejercicio 3)
    known = valid.join(customers, "customer_id", "left_semi")
    orphan = valid.join(customers, "customer_id", "left_anti").withColumn("reject_reason", F.lit("cliente inexistente"))
    rejects = (rows.filter(F.col("reject_reason").isNotNull()).unionByName(orphan)
               .select("order_id", "customer_id", "event_time", "reject_reason", "processed_at")
               .withColumn("batch_id", F.lit(batch_id)))
    merge_insert(known.select(SILVER_COLS), T_SILVER, ["order_id"])
    if not rejects.isEmpty():
        rejects.write.format("delta").mode("append").saveAsTable(T_REJECTS)
    build_gold()
    print(f"Lote {batch_id}: {rows.count()} eventos -> {known.count()} a Silver, {rejects.count()} rechazados")
    rows.unpersist()

# Lectura en streaming de la tabla Bronze que alimenta el Eventstream
stream = (spark.readStream.format("delta").table(T_BRONZE)
          .writeStream.foreachBatch(process_batch)
          .option("checkpointLocation", CHECKPOINT)
          .queryName("rt_bronze_to_gold"))
if RUN_MODE == "continuous":
    query = stream.trigger(processingTime=f"{TRIGGER_SECONDS} seconds").start()
    query.awaitTermination(RUN_SECONDS)
    query.stop()
else:
    query = stream.trigger(availableNow=True).start()
    query.awaitTermination()

print("Silver:", spark.table(T_SILVER).count(), "pedidos | rechazados:",
      spark.table(T_REJECTS).count() if spark.catalog.tableExists(T_REJECTS) else 0)
display(spark.table(T_G_KPIS))
display(spark.table(T_G_SLA).orderBy("sla_on_time_pct"))
