import argparse
import logging
from functools import wraps
import requests
from pymongo import MongoClient
from flytekit import task, workflow

# Configuración básica del logging
logging.basicConfig(
    format='%(asctime)s %(levelname)-6s %(message)s',
    level=logging.INFO,
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Decorador para registrar la ejecución
def log_execution(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} en ejecución...")
        try:
            result = func(*args, **kwargs)
            logger.info(f"{func.__name__} finalizó correctamente")
            return result
        except Exception as e:
            logger.error(f"{func.__name__} falló con error: {e}")
            raise
    return wrapper

# Función para obtener el hash del último bloque
def obtener_hash_ultimo_bloque(url: str = "https://blockchain.info/latestblock") -> str:
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        return data['hash']
    except requests.exceptions.RequestException as e:
        logger.error(f"Error al obtener el último bloque: {e}")
        return None

# Función para obtener la información de un bloque usando su hash
def obtener_informacion_bloque(block_hash: str) -> dict:
    url = f"https://blockchain.info/rawblock/{block_hash}"
    try:
        response = requests.get(url)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        logger.error(f"Error al obtener la información del bloque: {e}")
        return None

# Clase para manejar la conexión a MongoDB
class MongoDBHandler:
    def __init__(self, uri: str = "mongodb://localhost:27017/", db_name: str = "blockchain_db"):
        self.client = MongoClient(uri)
        self.db = self.client[db_name]
        self.coleccion_bloques = self.db["bloques"]

    def guardar_bloque(self, bloque: dict):
        hash_bloque = bloque["hash"]
        # Comprobamos si el bloque ya está en la base de datos
        if self.coleccion_bloques.find_one({"hash": hash_bloque}):
            logger.info("El bloque ya está almacenado en la base de datos.")
            return
        # Insertamos el bloque si no está presente
        self.coleccion_bloques.insert_one(bloque)
        logger.info(f"Bloque con hash {hash_bloque} guardado correctamente en MongoDB.")

    def consultar_bloque(self, block_hash: str) -> dict:
        return self.coleccion_bloques.find_one({"hash": block_hash})

# Task para obtener el hash del bloque
@log_execution
@task
def obtener_bloque_o_ultimo_hash(hash_bloque: str | None = None) -> str:
    if hash_bloque is None:
        return obtener_hash_ultimo_bloque()
    return hash_bloque

# Task para obtener la información del bloque y almacenarla
@log_execution
@task
def procesar_bloque(hash_bloque: str):
    mongodbhandler = MongoDBHandler()
    
    # Verificar si el bloque ya está almacenado en MongoDB
    bloque = mongodbhandler.consultar_bloque(hash_bloque)
    if bloque:
        logger.info(f"Bloque con hash {hash_bloque} recuperado de MongoDB.")
        return bloque
    
    # Si no está en la base de datos, lo obtenemos de la API
    bloque = obtener_informacion_bloque(hash_bloque)
    if bloque:
        mongodbhandler.guardar_bloque(bloque)
        return bloque
    else:
        logger.error("Error al obtener los datos del bloque.")
        return None

# Workflow que une el proceso completo
@log_execution
@workflow
def flujo_procesar_bloque(hash_bloque: str|None = None):
    hash_bloque = obtener_bloque_o_ultimo_hash(hash_bloque=hash_bloque)
    return procesar_bloque(hash_bloque=hash_bloque)

if __name__ == "__main__":
    # Configuración del parser de argumentos
    parser = argparse.ArgumentParser(description="Proceso de extracción de bloques de blockchain.")
    parser.add_argument(
        "hash_bloque",  # Argumento posicional que puede ser opcional
        nargs='?',  # Permite que el argumento sea opcional
        type=str,
        help="Hash de bloque específico para procesar (dejar vacío para obtener el último bloque)."
    )
    
    # Parsear los argumentos
    args = parser.parse_args()

    # Asignar None si no se proporciona el hash
    hash_bloque = args.hash_bloque if args.hash_bloque else None

    # Ejecución local por defecto
    resultado = flujo_procesar_bloque(hash_bloque=hash_bloque)