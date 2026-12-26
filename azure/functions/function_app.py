import json
import logging
from datetime import datetime, timezone
import azure.functions as func
import psycopg
from psycopg.rows import dict_row

app = func.FunctionApp()

SEUIL_SEC = 25            # humidité du sol (%) sous laquelle il faut irriguer
SEUIL_DEBIT_FUITE = 15    # débit (m3/h) anormalement élevé


def enregistrer(parcelle, ts, humidite, debit, temperature, pluie_mm, alertes):
    # Les paramètres PGHOST, PGUSER, PGPASSWORD, PGDATABASE, PGSSLMODE viennent de l'environnement.
    with psycopg.connect(connect_timeout=10, row_factory=dict_row) as conn:
        pid = conn.execute(
            """INSERT INTO parcelles (nom, device_id) VALUES (%s, %s)
               ON CONFLICT (device_id) DO UPDATE SET nom = parcelles.nom
               RETURNING id""",
            (str(parcelle), str(parcelle)),
        ).fetchone()["id"]
        # Intégration du débit : moyenne des deux débits successifs (trapèzes).
        # On ignore le premier point et les trous de télémétrie > 30 min pour
        # éviter de facturer un volume fictif pendant une coupure réseau.
        instant = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=timezone.utc)
        precedent = conn.execute(
            "SELECT ts, debit_m3h FROM mesures WHERE parcelle_id=%s AND ts < %s ORDER BY ts DESC LIMIT 1",
            (pid, instant),
        ).fetchone()
        volume_l = 0.0
        if precedent and precedent["debit_m3h"] is not None and debit is not None:
            secondes = (instant - precedent["ts"]).total_seconds()
            if 0 < secondes <= 1800:
                debit_moyen = (float(precedent["debit_m3h"]) + float(debit)) / 2.0
                volume_l = debit_moyen * (secondes / 3600.0) * 1000.0
        conn.execute(
            """INSERT INTO mesures (parcelle_id, ts, humidite_sol, debit_m3h, volume_l, temperature, pluie_mm)
               VALUES (%s, %s::timestamptz, %s, %s, %s, %s, %s)""",
            (pid, ts, humidite, debit, round(volume_l, 3), temperature, pluie_mm),
        )
        for type_alerte in alertes:
            conn.execute(
                """INSERT INTO alertes (parcelle_id, ts, type, detail)
                   VALUES (%s, %s::timestamptz, %s, %s)""",
                (pid, ts, type_alerte, f"humidite={humidite}%, debit={debit} m3/h"),
            )


@app.event_hub_message_trigger(
    arg_name="event",
    event_hub_name="mesures",
    connection="EVENTHUB_CONNECTION",
    consumer_group="cg-functions",
)
def traiter_mesure(event: func.EventHubEvent):
    m = json.loads(event.get_body().decode("utf-8"))
    parcelle = m["parcelle"]
    humidite = m["humidite_sol"]
    debit = m["debit_eau"]
    ts = m["ts"]
    temperature = m.get("temperature")
    pluie_mm = m.get("pluie_mm")

    alertes = []
    if humidite < SEUIL_SEC:
        alertes.append("IRRIGATION_NECESSAIRE")
    if debit > SEUIL_DEBIT_FUITE and humidite < SEUIL_SEC:
        alertes.append("FUITE_PROBABLE")   # beaucoup d'eau, sol toujours sec

    if alertes:
        logging.warning("ALERTE %s sur %s : %s (humidite=%s%%, debit=%s m3/h)",
                        alertes, parcelle, ts, humidite, debit)
    else:
        logging.info("OK %s : humidite=%s%%, debit=%s m3/h", parcelle, humidite, debit)

    try:
        enregistrer(parcelle, ts, humidite, debit, temperature, pluie_mm, alertes)
    except Exception:
        logging.exception("Ecriture PostgreSQL impossible")
        raise   # Event Hubs pourra rejouer le message
