import logging
from functools import wraps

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