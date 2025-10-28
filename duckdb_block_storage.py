import duckdb
import pymongo
from bitcoin_block_processor import MongoDBHandler
import requests
import logging
from flytekit import task, workflow
from typing import List, Dict, Tuple
import logging
from functools import wraps

# Configuración básica del logging
logging.basicConfig(
    format='%(asctime)s %(levelname)-6s %(message)s',
    level=logging.INFO,
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Archivo DuckDB en disco
DB_FILE = "blockchain_data.duckdb"

# Conexión global de DuckDB
con_duckdb = duckdb.connect(DB_FILE)

# Tarea Flytekit para crear tablas en DuckDB
@task
def crear_tablas_duckdb() -> None:
    logger.info("Intentando crear tablas en DuckDB...")
    con_duckdb.execute('''
    CREATE TABLE IF NOT EXISTS Blocks (
        hash TEXT PRIMARY KEY,
        prev_block TEXT,
        height BIGINT,
        time BIGINT
    );
    CREATE TABLE IF NOT EXISTS Transactions (
        hash TEXT PRIMARY KEY,
        block_hash TEXT REFERENCES Blocks(hash),
        time BIGINT
    );
    CREATE TABLE IF NOT EXISTS Inputs (
        tx_hash TEXT,
        prev_out_tx_index BIGINT,
        prev_out_tx_n BIGINT,
        address TEXT,
        FOREIGN KEY (tx_hash) REFERENCES Transactions(hash)
    );
    CREATE TABLE IF NOT EXISTS Outputs (
        tx_hash TEXT,
        tx_index BIGINT,         -- `tx_index` corresponde a `n` en `out`
        value BIGINT,
        address TEXT,
        FOREIGN KEY (tx_hash) REFERENCES Transactions(hash)
    );
    ''')
    con_duckdb.commit()
    logger.info("Tablas creadas en DuckDB (si no lo estaban previamente).")

# Tarea Flytekit para cargar y procesar datos desde MongoDB a DuckDB
@task
def cargar_datos_desde_mongo() -> None:
    logger.info("Cargando datos desde MongoDB a DuckDB...")
    mongo_handler = MongoDBHandler() # Conexión automática a nuestra BBDD de mongo
    block_collection = mongo_handler.coleccion_bloques

    # Listas para inserciones en bloque
    blocks_data: List[Tuple] = []
    transactions_data: List[Tuple] = []
    inputs_data: List[Tuple] = []
    outputs_data: List[Tuple] = []

    # Recuperar todos los datos de verificación de duplicados en una sola consulta
    existing_data = con_duckdb.execute('''
        SELECT 'Blocks' AS table_name, hash AS key1, NULL AS key2 FROM Blocks
        UNION ALL
        SELECT 'Transactions', hash, NULL FROM Transactions
        UNION ALL
        SELECT 'Inputs', tx_hash, prev_out_tx_index FROM Inputs
        UNION ALL
        SELECT 'Outputs', tx_hash, tx_index FROM Outputs;
    ''').fetchall()

    # Organizar los datos recuperados en conjuntos por tabla para verificación de duplicados
    existing_blocks = {row[1] for row in existing_data if row[0] == 'Blocks'}
    existing_transactions = {row[1] for row in existing_data if row[0] == 'Transactions'}
    existing_inputs = {(row[1], row[2]) for row in existing_data if row[0] == 'Inputs'}
    existing_outputs = {(row[1], row[2]) for row in existing_data if row[0] == 'Outputs'}

    # Recuperar los datos desde MongoDB
    bloques = block_collection.find({})

    # Procesar datos desde MongoDB
    for bloque in bloques:
        if bloque['hash'] not in existing_blocks:
            # Filtramos solo si 'hash', 'prev_block', 'height', y 'time' no son None
            block_data = (
                bloque['hash'], 
                bloque['prev_block'] if bloque['prev_block'] is not None else None, 
                bloque['height'] if bloque['height'] is not None else None, 
                bloque['time'] if bloque['time'] is not None else None
            )
            # Si todos los datos son válidos, lo añadimos
            if all(item is not None for item in block_data):
                blocks_data.append(block_data)
            
            for tx in bloque['tx']:
                # Verificamos si la transacción ya existe
                if tx['hash'] not in existing_transactions:
                    # Filtramos si 'hash' y 'time' de la transacción no son None
                    tx_data = (tx['hash'], bloque['hash'], tx['time'] if tx['time'] is not None else None)
                    if all(item is not None for item in tx_data):
                        transactions_data.append(tx_data)
                        
                for entrada in tx['inputs']:
                    # Generamos datos de entrada si no hay None en tx_hash o en los valores necesarios de entrada
                    if 'prev_out' in entrada and entrada['prev_out'] is not None:
                        input_data = (
                            tx['hash'], 
                            entrada['prev_out'].get('tx_index'),  # tx_index de la salida anterior
                            entrada['prev_out'].get('n'),         # n de la salida anterior
                            entrada['prev_out'].get('addr')       # dirección de la salida anterior
                        )
                        # Filtramos valores None antes de añadir
                        if input_data[0] is not None and input_data[1] is not None:
                            if (input_data[0], input_data[1]) not in existing_inputs:
                                inputs_data.append(input_data)
                    
                for salida in tx['out']:
                    # Generamos datos de salida solo si tx_hash y `n` en out son válidos
                    output_data = (
                        tx['hash'], 
                        salida['n'],                   # `n` en `out` corresponde a `tx_index`
                        salida['value'], 
                        salida.get('addr', None)       # Dirección si está disponible
                    )
                    # Filtramos valores None antes de añadir
                    if output_data[0] is not None and output_data[1] is not None:
                        if (output_data[0], output_data[1]) not in existing_outputs:
                            outputs_data.append(output_data)

    # Insertar datos en DuckDB si es necesario
    if blocks_data:
        con_duckdb.executemany('''
            INSERT INTO Blocks (hash, prev_block, height, time)
            VALUES (?, ?, ?, ?);
        ''', blocks_data)

    if transactions_data:
        con_duckdb.executemany('''
            INSERT INTO Transactions (hash, block_hash, time)
            VALUES (?, ?, ?);
        ''', transactions_data)

    if inputs_data:
        con_duckdb.executemany('''
            INSERT INTO Inputs (tx_hash, prev_out_tx_index, prev_out_tx_n, address)
            VALUES (?, ?, ?, ?);
        ''', inputs_data)

    if outputs_data:
        con_duckdb.executemany('''
            INSERT INTO Outputs (tx_hash, tx_index, value, address)
            VALUES (?, ?, ?, ?);
        ''', outputs_data)

    con_duckdb.commit()
    logger.info("Datos cargados desde MongoDB a DuckDB.")

# Tarea Flytekit para realizar consultas intersantes en DuckDB
@task
def realizar_consultas() -> None:
    logger.info(f"Realizando consultas en DuckDB...")
    # Consultas
    block_info = con_duckdb.execute("SELECT hash, height, time FROM Blocks").fetchall()
    total_transactions = con_duckdb.execute("SELECT COUNT(*) FROM Transactions").fetchone()[0]
    total_btc_transferred = con_duckdb.execute("SELECT SUM(value) FROM Outputs").fetchone()[0]
    sending_addresses_count = con_duckdb.execute("SELECT COUNT(DISTINCT address) FROM Inputs").fetchone()[0]
    receiving_addresses_count = con_duckdb.execute("SELECT COUNT(DISTINCT address) FROM Outputs").fetchone()[0]
    top_receiving_addresses = con_duckdb.execute(
        "SELECT address, SUM(value) as total_received FROM Outputs GROUP BY address ORDER BY total_received DESC LIMIT 10"
    ).fetchall()

    # Mostrar resultados en consola
    logger.info(f"Información del bloque: {block_info}")
    logger.info(f"Número total de transacciones: {total_transactions}")
    logger.info(f"Suma total de BTC transferidos: {total_btc_transferred}")
    logger.info(f"Número de direcciones que enviaron BTC: {sending_addresses_count}")
    logger.info(f"Número de direcciones que recibieron BTC: {receiving_addresses_count}")
    logger.info(f"Top 10 direcciones que recibieron la mayor cantidad de BTC: {top_receiving_addresses}")
    
    logger.info(f"Consultas en DuckDB realizadas correctamente")

# Definir el workflow Flyte
@workflow
def workflow_procesar_y_almacenar_bloques() -> None:
    crear_tablas_duckdb()
    cargar_datos_desde_mongo()
    realizar_consultas()

# Ejecución del workflow
if __name__ == "__main__":
    workflow_procesar_y_almacenar_bloques()