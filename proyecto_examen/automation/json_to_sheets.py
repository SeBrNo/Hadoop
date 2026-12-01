#!/usr/bin/env python3
"""
Script de automatización para transferir resultados JSON generados por Apache Spark
desde el volumen Docker (/opt/proyecto_examen/output) hacia Google Sheets.

Requisitos:
  1. Archivo de credenciales de Google Service Account (credentials.json).
  2. ID del Google Sheet compartido con el correo de la Service Account.
"""

import argparse
import glob
import json
import logging
import os
import sys
from datetime import datetime, timezone

import gspread
from google.oauth2.service_account import Credentials

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("json-to-sheets")

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

INDICATOR_MAPPINGS = [
    {
        "folder": "indicador_1_resumen_ciudades",
        "sheet_name": "Resumen_Ciudades",
    },
    {
        "folder": "indicador_2_excedencia_oms",
        "sheet_name": "Excedencia_OMS",
    },
    {
        "folder": "indicador_3_ratio_horario",
        "sheet_name": "Perfil_Horario",
    },
]


def read_spark_json_folder(folder_path: str) -> list:
    """Lee todos los archivos part-*.json (JSON Lines) generados por Spark."""
    pattern = os.path.join(folder_path, "part-*.json")
    files = sorted(glob.glob(pattern))
    if not files:
        logger.warning("No se encontraron archivos JSON en: %s", folder_path)
        return []

    records = []
    for file_path in files:
        with open(file_path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    return records


def sync_records_to_worksheet(spreadsheet, sheet_name: str, records: list, synced_at: str):
    """Crea o limpia la pestaña indicada y carga los registros JSON."""
    if not records:
        logger.warning("Sin registros para actualizar en pestaña '%s'.", sheet_name)
        return

    headers = list(records[0].keys()) + ["synced_to_sheets_at"]
    rows = [headers]
    for rec in records:
        row = [rec.get(col, "") for col in records[0].keys()] + [synced_at]
        rows.append(row)

    try:
        worksheet = spreadsheet.worksheet(sheet_name)
    except gspread.WorksheetNotFound:
        worksheet = spreadsheet.add_worksheet(title=sheet_name, rows=100, cols=len(headers) + 2)

    worksheet.clear()
    worksheet.update(range_name="A1", values=rows)
    logger.info(
        "Pestaña '%s' actualizada con %d filas (%d columnas).",
        sheet_name,
        len(records),
        len(headers),
    )


def main():
    parser = argparse.ArgumentParser(
        description="Transfiere resultados JSON de Spark a Google Sheets"
    )
    parser.add_argument(
        "--output-dir",
        default=os.path.join(os.path.dirname(os.path.dirname(__file__)), "output"),
        help="Directorio raíz de salida JSON de Spark",
    )
    parser.add_argument(
        "--credentials",
        default=os.environ.get("GOOGLE_CREDENTIALS_PATH", "credentials.json"),
        help="Ruta al archivo JSON de la Service Account",
    )
    parser.add_argument(
        "--spreadsheet-id",
        default=os.environ.get("SPREADSHEET_ID", ""),
        help="ID del Google Sheet destino",
    )
    args = parser.parse_args()

    if not args.spreadsheet_id:
        logger.error("Debe especificar --spreadsheet-id o definir la variable SPREADSHEET_ID.")
        return 1

    if not os.path.exists(args.credentials):
        logger.error("No se encontró el archivo de credenciales: %s", args.credentials)
        return 1

    creds = Credentials.from_service_account_file(args.credentials, scopes=SCOPES)
    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(args.spreadsheet_id)
    synced_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    logger.info("Conectado a Google Sheet: '%s'", spreadsheet.title)

    for mapping in INDICATOR_MAPPINGS:
        folder_path = os.path.join(args.output_dir, mapping["folder"])
        records = read_spark_json_folder(folder_path)
        sync_records_to_worksheet(spreadsheet, mapping["sheet_name"], records, synced_at)

    logger.info("Sincronización automatizada completada exitosamente.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
