from bitcoin_block_processor import MongoDBHandler
from neo4j import GraphDatabase
import logging
from flytekit import task, workflow

# Configuración básica del logging
logging.basicConfig(
    format='%(asctime)s %(levelname)-6s %(message)s',
    level=logging.INFO,
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Configuración de la conexión a Neo4j
class Neo4jHandler:
    def __init__(self, uri: str, user: str, password: str, database: str = "blockchain"):
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.database = database
        self.session = self.driver.session(database=self.database)  # USAR SESION 

    def close(self):
        self.session.close()  # Cerrar la sesión
        self.driver.close()
    
    def create_schema(self):
        """
        Define el esquema del grafo en Neo4j: nodos y relaciones sin datos.
        """
        logger.info("Definiendo el esquema del grafo en Neo4j...")
        
        # Actualizamos la sintaxis para las restricciones de unicidad
        self.session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (b:Block) REQUIRE b.hash IS UNIQUE")
        self.session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (t:Transaction) REQUIRE t.txid IS UNIQUE")
        self.session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (a:Address) REQUIRE a.address IS UNIQUE")
        
        logger.info("Esquema de nodos creado exitosamente.")

    def insert_data(self, blocks_data, transactions_data, inputs_data, outputs_data):
        """
        Inserta los datos de bloques, transacciones, entradas y salidas en el grafo.
        """
        logger.info("Insertando datos en Neo4j...")

        for block in blocks_data:
            self.session.run("""
                MERGE (b:Block {hash: $hash})
                SET b.height = $height, b.time = $time
            """, hash=block[0], height=block[2], time=block[3])

        for tx in transactions_data:
            self.session.run("""
                MATCH (b:Block {hash: $block_hash})
                MERGE (t:Transaction {hash: $tx_hash})
                SET t.time = $time
                MERGE (b)-[:CONTAINS]->(t)
            """, block_hash=tx[1], tx_hash=tx[0], time=tx[2])

        for inp in inputs_data:
            self.session.run("""
                MATCH (t:Transaction {hash: $tx_hash})
                MERGE (a:Address {address: $address})
                MERGE (a)-[:INPUT {value: $value}]->(t)
            """, tx_hash=inp[0], address=inp[3], value=inp[2])

        for out in outputs_data:
            self.session.run("""
                MATCH (t:Transaction {hash: $tx_hash})
                MERGE (a:Address {address: $address})
                MERGE (t)-[:OUTPUT {value: $value}]->(a)
            """, tx_hash=out[0], address=out[3], value=out[2])

        logger.info("Datos insertados en Neo4j.")

    def run_query(self, query: str, **params):
        # Usar self.session para ejecutar la consulta
        return self.session.run(query, **params)

# Tarea Flytekit para cargar y procesar datos desde MongoDB a Neo4j
@task
def cargar_datos_desde_mongo_neo4j():
    logger.info("Cargando datos desde MongoDB a Neo4j...")

    # Crear instancia de MongoDBHandler para manejar la conexión a MongoDB
    mongo_handler = MongoDBHandler()
    block_collection = mongo_handler.coleccion_bloques

    # Crear el esquema del grafo en Neo4j antes de insertar datos
    neo4j_handler.create_schema()

    bloques = block_collection.find({})

    # Iterar sobre cada bloque y sus transacciones
    for bloque in bloques:
        # Verificar si el bloque ya existe en Neo4j
        block_exists = neo4j_handler.run_query("""
            MATCH (b:Block {hash: $hash})
            RETURN b.hash
        """, hash=bloque['hash'])

        # Si el bloque no existe, procesar e insertar sus datos
        if not block_exists:
            # Insertar el bloque
            neo4j_handler.run_query("""
                MERGE (b:Block {hash: $hash})
                SET b.height = $height, b.time = $time
            """, hash=bloque['hash'], height=bloque['height'], time=bloque['time'])
            
            # Insertar transacciones, entradas y salidas del bloque
            for tx in bloque['tx']:
                # Verificar si la transacción ya existe en Neo4j
                tx_exists = neo4j_handler.run_query("""
                    MATCH (t:Transaction {hash: $tx_hash})
                    RETURN t.hash
                """, tx_hash=tx['hash'])

                if not tx_exists:
                    # Insertar la transacción y la relación con el bloque
                    neo4j_handler.run_query("""
                        MATCH (b:Block {hash: $block_hash})
                        MERGE (t:Transaction {hash: $tx_hash})
                        SET t.time = $time
                        MERGE (b)-[:CONTAINS]->(t)
                    """, block_hash=bloque['hash'], tx_hash=tx['hash'], time=tx['time'])

                    # Procesar entradas de la transacción
                    for entrada in tx['inputs']:
                        addr = entrada['prev_out'].get('addr')
                        if addr:
                            # Verificar si la entrada ya existe en Neo4j
                            input_exists = neo4j_handler.run_query("""
                                MATCH (a:Address {address: $address})-[:INPUT]->(t:Transaction {hash: $tx_hash})
                                RETURN a.address
                            """, address=addr, tx_hash=tx['hash'])
                            
                            if not input_exists:
                                # Insertar la entrada
                                neo4j_handler.run_query("""
                                    MATCH (t:Transaction {hash: $tx_hash})
                                    MERGE (a:Address {address: $address})
                                    MERGE (a)-[:INPUT {value: $value}]->(t)
                                """, tx_hash=tx['hash'], address=addr, value=entrada['prev_out'].get('value', 0))

                    # Procesar salidas de la transacción
                    for salida in tx['out']:
                        addr = salida.get('addr')
                        if addr:
                            # Verificar si la salida ya existe en Neo4j
                            output_exists = neo4j_handler.run_query("""
                                MATCH (t:Transaction {hash: $tx_hash})-[:OUTPUT]->(a:Address {address: $address})
                                RETURN a.address
                            """, tx_hash=tx['hash'], address=addr)
                            
                            if not output_exists:
                                # Insertar la salida
                                neo4j_handler.run_query("""
                                    MATCH (t:Transaction {hash: $tx_hash})
                                    MERGE (a:Address {address: $address})
                                    MERGE (t)-[:OUTPUT {value: $value}]->(a)
                                """, tx_hash=tx['hash'], address=addr, value=salida.get('value', 0))

    logger.info("Datos cargados en Neo4j.")

# Consultas Cypher a Neo4j
@task
def consultas_neo4j():
    logger.info("Realizando consultas en Neo4j...")

    queries = {
        "Información del bloque": "MATCH (b:Block) RETURN b.hash, b.height, b.time",
        "Total de transacciones": "MATCH (b:Block)-[:CONTAINS]->(t:Transaction) RETURN count(t) AS total_transactions",
        "Total BTC transferidos": "MATCH (t:Transaction)-[o:OUTPUT]->() RETURN sum(o.value) AS total_btc_transferred",
        "Número de direcciones que han enviado BTC": "MATCH (a:Address)-[:INPUT]->(t:Transaction) RETURN count(DISTINCT a) AS num_senders",
        "Número de direcciones que han recibido BTC": "MATCH (t:Transaction)-[:OUTPUT]->(a:Address) RETURN count(DISTINCT a) AS num_receivers",
        "Top 10 direcciones que han recibido BTC": """
            MATCH (t:Transaction)-[o:OUTPUT]->(a:Address)
            RETURN a.address, sum(o.value) AS total_received
            ORDER BY total_received DESC LIMIT 10
        """,
        "Top 10 direcciones influyentes": """
            MATCH (a:Address)
            OPTIONAL MATCH (a)-[:INPUT]->(t1:Transaction)
            OPTIONAL MATCH (t2:Transaction)-[:OUTPUT]->(a)
            RETURN a.address, (count(DISTINCT t1) + count(DISTINCT t2)) AS influence
            ORDER BY influence DESC LIMIT 10
        """,
        "Top 10 direcciones con mayor flujo de salida": """
            MATCH (a:Address)-[:INPUT]->(t1:Transaction)-[:OUTPUT]->(b:Address)
            RETURN a.address, count(DISTINCT b) AS outgoing_flow
            ORDER BY outgoing_flow DESC LIMIT 10
        """
    }

    for desc, query in queries.items():
        records = neo4j_handler.run_query(query)
        logger.info(f"{desc}:")
        
        if records:
            formatted_records = [
                {key: record[key] for key in record.keys()} for record in records
            ]
            for record in formatted_records:
                print(f"  - {record}")
        else:
            print("  - No se encontraron resultados.")
            
    logger.info(f"Consultas en Neo4j realizadas correctamente")

# Workflow Flyte
@workflow
def workflow_procesar_y_almacenar_bloques():
    cargar_datos_desde_mongo_neo4j()
    consultas_neo4j()

# Ejecución
if __name__ == "__main__":
    # Conexión global a Neo4j:
    neo4j_handler = Neo4jHandler(uri="neo4j://localhost:7687", user="neo4j", password="Block_Chain")
    workflow_procesar_y_almacenar_bloques()
    neo4j_handler.close()