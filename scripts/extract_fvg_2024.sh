#!/bin/bash

# Script: extract_norditalia_2024.sh
# Descrizione: Estrae dati QA consolidati 2024 per FVG

# ============================================================================
# CONFIGURAZIONE
# ============================================================================

# Email per autenticazione API EEA (MODIFICARE QUESTO!)
EMAIL="giovanni.bonafe@arpa.fvg.it"

# Directory di lavoro
SRC_DIR="/u/arpa/bonafeg/src/aqobs_eea/scripts"
BASE_DIR="/u/arpa/bonafeg/src/aqobs_eea/work/fvg_data_2024"
DOWNLOAD_DIR="${BASE_DIR}/downloads"
METADATA_DIR="${BASE_DIR}/metadata"
VOCAB_DIR="${BASE_DIR}/vocabularies"
OUTPUT_DIR="${BASE_DIR}/output"

# Creazione directory
mkdir -p "${DOWNLOAD_DIR}" "${METADATA_DIR}" "${VOCAB_DIR}" "${OUTPUT_DIR}" "${DOWNLOAD_DIR}"

# Parametri geografici - FVG
# Bounding box approssimativo 
MIN_LON=12.30   # Longitudine minima (ovest)
MAX_LON=14.00   # Longitudine massima (est)
MIN_LAT=45.45   # Latitudine minima (sud)
MAX_LAT=46.70   # Latitudine massima (nord)

# Paesi target
COUNTRIES="IT"  # Italia

# Anno target
START_DATE="2024-01-01"
END_DATE="2024-12-31"

# Dataset (E1a per dati validati/consolidati)
DATASET="E1a"
POLLUTANTS="PM10 PM2.5 NO2 O3 SO2 C6H6 CO Pb As Cd Ni BaP NOx"


# ============================================================================
# FUNZIONI DI UTILITY
# ============================================================================

log_info() {
    echo "[INFO] $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_error() {
    echo "[ERROR] $(date '+%Y-%m-%d %H:%M:%S') - $1" >&2
}

check_command() {
    if ! command -v "$1" &> /dev/null; then
        log_error "Comando '$1' non trovato. Per favore installalo prima di procedere."
        exit 1
    fi
}

# ============================================================================
# VERIFICA AMBIENTE
# ============================================================================

log_info "Verifica ambiente e dipendenze..."

# Verifica se Python è disponibile
check_command "python"

# Verifica se conda è disponibile (opzionale ma raccomandato)
if command -v "conda" &> /dev/null; then
    log_info "Conda trovato. Attivazione ambiente eea_env..."
    # Se hai già creato l'ambiente, attivalo:
    source activate eea_env
    # Altrimenti, crealo con:
    # conda create -n eea_env python=3.8 pandas numpy requests pyarrow
fi

# ============================================================================
# 1. SCARICA DATI GREZZI
# ============================================================================

log_info "Step 1: Download dati misure EEA per il 2024..."

python ${SRC_DIR}/download_eea_e1a_e2a.py \
    --email "${EMAIL}" \
    --countries ${COUNTRIES} \
    --dataset "${DATASET}" \
    --pollutants ${POLLUTANTS} \
    --download-dir "${DOWNLOAD_DIR}" \
    --verbose

# ============================================================================
# 2. SCARICA METADATI STAZIONI
# ============================================================================

log_info "Step 2: Download metadati stazioni..."

python ${SRC_DIR}/download_eea_metadata.py \
    --output-dir "${METADATA_DIR}" \
    --output-filename "stations_metadata.csv" \
    --verbose \
    --force

# ============================================================================
# 3. SCARICA VOCABOLARI
# ============================================================================

log_info "Step 3: Download vocabolari EEA..."

python ${SRC_DIR}/download_eea_vocabularies.py \
    --vocabulary all \
    --download-dir "${VOCAB_DIR}" \
    --verbose

# ============================================================================
# 5. FILTRA PER BOUNDING BOX E ANNO 2024
# ============================================================================

log_info "Step 5: Filtraggio dati per bounding box, POLLUTANTS e periodo 2024..."

python ${SRC_DIR}/extract_eea_bbox.py \
    --indir "${DOWNLOAD_DIR}" \
    --metadata "${METADATA_DIR}/stations_metadata.csv" \
    --out "${OUTPUT_DIR}/fvg_2024_raw.csv" \
    --bbox "${MIN_LON}" "${MAX_LON}" "${MIN_LAT}" "${MAX_LAT}" \
    --pollutants ${POLLUTANTS} \
    --start "${START_DATE}" \
    --end "${END_DATE}" \
    --verbose

# ============================================================================
# 6. ARRICCHISCI DATI CON METADATI E VOCABOLARI
# ============================================================================

log_info "Step 6: Arricchimento dati con metadati e vocabolari..."

python ${SRC_DIR}/enrich_eea_data.py \
    --input "${OUTPUT_DIR}/fvg_2024_raw.csv" \
    --output "${OUTPUT_DIR}/fvg_2024_enriched.csv" \
    --metadata "${METADATA_DIR}/stations_metadata.csv" \
    --vocab-dir "${VOCAB_DIR}" \
    --verbose

# ============================================================================
# FINE SCRIPT
# ============================================================================

log_info "Estrazione completata con successo!"
log_info "Dati salvati in: ${OUTPUT_DIR}"

# Mostra dimensione file generati
log_info "Dimensione file generati:"
du -h "${OUTPUT_DIR}"/*.csv 2>/dev/null || echo "File CSV non trovati"

echo ""
echo "================================================"
echo "ESTRAZIONE COMPLETATA"
echo "================================================"
echo "Per riassumere:"
echo "1. Dati scaricati e filtrati per FVG"
echo "2. Periodo: tutto il 2024"
echo "3. Dataset: ${DATASET} (dati validati/consolidati)"
echo "4. Output principale: ${OUTPUT_DIR}/fvg_2024_enriched.csv"
echo "================================================"