import logging
from logging.handlers import RotatingFileHandler
import os
from datetime import datetime

def configurar_logging(name):
    """
    Retorna un logger configurado para ETL.
    - Log a archivo
    - Log a consola
    - Evita handlers duplicados
    """

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    if logger.handlers:
        return logger

    log_dir = 'logs'
    os.makedirs(log_dir, exist_ok=True)

    fecha = datetime.now().strftime('%Y-%m-%d')
    log_file = os.path.join(log_dir, f'etl_{fecha}.log')

    formatter = logging.Formatter(fmt='%(asctime)s | %(levelname)s | %(name)s | %(message)s',datefmt='%Y-%m-%d %H:%M:%S')

    file_handler = RotatingFileHandler(log_file, maxBytes=5*1024*1024, backupCount=7,encoding='utf-8')
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.INFO)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.ERROR)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger