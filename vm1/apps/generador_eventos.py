"""Generador de eventos judiciales sintéticos (v1) con suciedad controlada."""

import argparse
import csv
import json
import logging
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterator, List, Optional

from faker import Faker

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("generador_eventos")

DISTRITO_PESOS = [
    ("SANTA CRUZ", 25),
    ("LA PAZ", 22),
    ("COCHABAMBA", 18),
    ("CHUQUISACA", 7),
    ("POTOSI", 7),
    ("ORURO", 6),
    ("TARIJA", 6),
    ("BENI", 5),
    ("PANDO", 4),
]
MATERIAS = ["PENAL", "CIVIL", "FAMILIA", "SOCIAL", "ADMINISTRATIVO"]
MATERIA_PESOS = [40, 25, 20, 10, 5]
ESTADOS = ["EN_TRAMITE", "RESUELTO", "ARCHIVADO", "EN_APELACION"]
ESTADO_PESOS = [60, 25, 10, 5]
MOTIVOS_SUSPENSION = [
    "INASISTENCIA_PARTE",
    "FALTA_NOTIFICACION",
    "RECUSACION",
    "PERICIA_PENDIENTE",
    "FUERZA_MAYOR",
]
TIPOS_ACTUACION = [
    "PROVIDENCIA",
    "MEMORIAL",
    "NOTIFICACION",
    "PERICIA",
    "INSPECCION",
    "ALEGATO",
]
TIPOS_RESOLUCION = ["SENTENCIA", "AUTO_INTERLOCUTORIO", "AUTO_DEFINITIVO", "SOBRESEIMIENTO"]
RESULTADOS_RES = ["FUNDADA", "INFUNDADA", "PROBADA", "IMPROBADA", "CONDENATORIA", "ABSOLUTORIA"]


def cargar_juzgados(ruta_csv: str) -> Dict[str, List[Dict[str, str]]]:
    por_distrito: Dict[str, List[Dict[str, str]]] = {}
    if os.path.exists(ruta_csv):
        with open(ruta_csv, encoding="utf-8") as f:
            for row in csv.DictReader(f):
                por_distrito.setdefault(row["distrito_judicial"], []).append(row)
    return por_distrito


def _poisson_acotado(rng: random.Random, lam: float = 8.0, minimo: int = 5, maximo: int = 25) -> int:
    # Algoritmo de Knuth para Poisson
    import math

    l_val = math.exp(-lam)
    k = 0
    p = 1.0
    while p > l_val:
        k += 1
        p *= rng.random()
    return max(minimo, min(maximo, k - 1))


def generar_stream_eventos(
    total: int,
    seed: int = 42,
    catalogo_csv: str = "/opt/data/catalogo_juzgados.csv",
) -> Iterator[Dict[str, object]]:
    """Genera exactamente `total` eventos judiciales sintéticos."""
    try:
        fk = Faker("es_ES")
    except Exception:
        fk = Faker("es_MX")
    Faker.seed(seed)
    rng = random.Random(seed)
    juzgados_por_distrito = cargar_juzgados(catalogo_csv)

    distritos = [d for d, _ in DISTRITO_PESOS]
    d_pesos = [w for _, w in DISTRITO_PESOS]

    generados = 0
    causa_seq = 1
    ultimos_evento_ids: List[str] = []

    while generados < total:
        distrito = rng.choices(distritos, weights=d_pesos, k=1)[0]
        materia = rng.choices(MATERIAS, weights=MATERIA_PESOS, k=1)[0]
        candidatos = [
            j for j in juzgados_por_distrito.get(distrito, []) if j["materia_principal"] == materia
        ] or juzgados_por_distrito.get(distrito, [])
        if candidatos:
            juz = rng.choice(candidatos)
            juzgado_id = juz["juzgado_id"]
            juzgado_nombre = juz["nombre_juzgado"]
        else:
            juzgado_id = f"JUZ-{distrito[:3]}-001"
            juzgado_nombre = f"Juzgado Público {materia.title()} 1 - {distrito}"

        ahora = datetime.now(timezone.utc)
        # 15% de causas con retardación > 730 días
        if rng.random() < 0.15:
            dias_ant = rng.randint(731, 1100)
        elif materia == "PENAL":
            dias_ant = rng.randint(180, 365)
        else:
            dias_ant = rng.randint(90, 180)

        fecha_ing = (ahora - timedelta(days=dias_ant)).date()
        estado_causa = rng.choices(ESTADOS, weights=ESTADO_PESOS, k=1)[0]
        fecha_res: Optional[str] = None
        if estado_causa in ("RESUELTO", "ARCHIVADO"):
            plazo_real = rng.randint(30, dias_ant)
            fecha_res = (fecha_ing + timedelta(days=plazo_real)).isoformat()

        causa_obj = {
            "id_causa": f"CAU-{causa_seq:07d}",
            "nro_expediente": f"EXP-{fecha_ing.year}-{causa_seq:07d}",
            "materia": materia,
            "distrito_judicial": distrito,
            "juzgado_id": juzgado_id,
            "juzgado": juzgado_nombre,
            "tipo_proceso": "ORDINARIO" if materia != "FAMILIA" else "ASISTENCIA_FAMILIAR",
            "fecha_ingreso": fecha_ing.isoformat(),
            "fecha_resolucion": fecha_res,
            "estado_actual": estado_causa,
        }
        causa_seq += 1

        n_eventos = _poisson_acotado(rng, lam=8.0, minimo=5, maximo=25)
        for idx_ev in range(n_eventos):
            if generados >= total:
                break

            if idx_ev == 0:
                tipo_ev = "INGRESO_CAUSA"
            elif idx_ev == n_eventos - 1 and estado_causa in ("RESUELTO", "ARCHIVADO"):
                tipo_ev = "RESOLUCION"
            elif materia == "PENAL" and rng.random() < 0.35:
                tipo_ev = "AUDIENCIA"
            else:
                tipo_ev = rng.choices(["ACTUACION", "AUDIENCIA", "RESOLUCION"], weights=[60, 28, 12], k=1)[0]

            ts_emision = (ahora - timedelta(seconds=rng.randint(0, 60))).isoformat()
            ev_id = str(uuid.UUID(int=rng.getrandbits(128)))

            causa_ev = dict(causa_obj)
            # Suciedad controlada (~1.5%)
            roll_sucio = rng.random()
            if roll_sucio < 0.004:
                causa_ev["id_causa"] = None  # type: ignore[assignment]
            elif roll_sucio < 0.008 and ultimos_evento_ids:
                ev_id = rng.choice(ultimos_evento_ids)
            elif roll_sucio < 0.012:
                tipo_ev = "TIPO_INVALIDO"
            elif roll_sucio < 0.016:
                causa_ev["materia"] = str(causa_ev["materia"]).lower()

            if len(ultimos_evento_ids) < 200:
                ultimos_evento_ids.append(ev_id)

            suspendida = tipo_ev == "AUDIENCIA" and rng.random() < 0.28
            evento = {
                "evento_id": ev_id,
                "timestamp": ts_emision,
                "tipo_evento": tipo_ev,
                "causa": causa_ev,
                "actuacion": {
                    "id_actuacion": f"ACT-{generados+1:08d}",
                    "tipo": rng.choice(TIPOS_ACTUACION),
                    "descripcion": fk.sentence(nb_words=6),
                    "usuario_responsable": fk.user_name(),
                    "duracion_minutos": rng.randint(10, 120),
                },
                "audiencia": {
                    "suspendida": suspendida,
                    "motivo_suspension": rng.choice(MOTIVOS_SUSPENSION) if suspendida else None,
                },
                "resolucion": {
                    "tipo_resolucion": rng.choice(TIPOS_RESOLUCION) if tipo_ev == "RESOLUCION" else None,
                    "resultado": rng.choice(RESULTADOS_RES) if tipo_ev == "RESOLUCION" else None,
                    "plazo_dias": dias_ant if tipo_ev == "RESOLUCION" else None,
                },
                "sujetos": [
                    {
                        "rol": "DEMANDANTE" if materia != "PENAL" else "VICTIMA",
                        "tipo_persona": rng.choice(["NATURAL", "JURIDICA"]),
                        "departamento": distrito,
                    },
                    {
                        "rol": "DEMANDADO" if materia != "PENAL" else "IMPUTADO",
                        "tipo_persona": "NATURAL",
                        "departamento": distrito,
                    },
                ],
            }
            generados += 1
            yield evento


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera eventos judiciales sintéticos en JSONL")
    parser.add_argument("--total", type=int, default=1000, help="Cantidad de eventos a generar")
    parser.add_argument("--seed", type=int, default=42, help="Semilla aleatoria")
    parser.add_argument("--out", default="/opt/data/eventos_muestra.jsonl", help="Archivo de salida")
    parser.add_argument("--catalogo", default="/opt/data/catalogo_juzgados.csv", help="Catálogo CSV")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    count = 0
    with open(args.out, "w", encoding="utf-8") as f:
        for ev in generar_stream_eventos(args.total, seed=args.seed, catalogo_csv=args.catalogo):
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            count += 1
    logger.info("Generados %d eventos en %s", count, args.out)


if __name__ == "__main__":
    main()
