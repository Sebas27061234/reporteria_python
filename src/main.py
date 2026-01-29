import argparse
import time
import sys
from . import utils
from . import logging_config
from .packages import (centros_etl,plan_cuentas_etl,qh80_etl,movsuspenso_etl,scr_etl,saldosctamn_etl,saldosctame_etl,saldosofcmn_etl,saldosofcme_etl)

logger = logging_config.configurar_logging(__name__)
#python -m  src.main all
def main():
    # 1. Inicialización de Logger y Argumentos
    parser = argparse.ArgumentParser(description="Orquestador de procesos ETL.")
    parser.add_argument('nombre_paquete', help="El nombre del paquete a ejecutar")
    args = parser.parse_args()

    # Carga de recursos iniciales
    config = utils.cargar_configuracion()
    fecha_contable = utils.calcular_fecha_contable()

    # --- DICCIONARIO DE MAPEO ---
    # Definimos qué función ejecutar para cada argumento.
    # Lambda se usa para pasar parámetros sin ejecutar la función inmediatamente.
    paquetes = {
        'centros':      lambda: centros_etl.run(config, fecha_contable),
        'plan_cuentas': lambda: plan_cuentas_etl.run(config, fecha_contable),
        'qh80':         lambda: qh80_etl.run(config, fecha_contable),
        'movsus':       lambda: movsuspenso_etl.run(config, fecha_contable),
        'scr':          lambda: scr_etl.run(config, fecha_contable),
        'salctamn':     lambda: saldosctamn_etl.run(config),
        'salctame':     lambda: saldosctame_etl.run(config),
        'salofcmn':     lambda: saldosofcmn_etl.run(config),
        'salofcme':     lambda: saldosofcme_etl.run(config),
    }

    inicio = time.time()
    paquetes_a_ejecutar = []
    if args.nombre_paquete == 'all':
        paquetes_a_ejecutar = paquetes.items()

    elif args.nombre_paquete == 'saldos':
        paquetes_a_ejecutar = [
            ('salctamn', paquetes['salctamn']),
            ('salctame', paquetes['salctame']),
            ('salofcmn', paquetes['salofcmn']),
            ('salofcme', paquetes['salofcme'])
        ]
    
    elif args.nombre_paquete in paquetes:
        paquetes_a_ejecutar = [(args.nombre_paquete, paquetes[args.nombre_paquete])]

    else:
        logger.error(f"El paquete '{args.nombre_paquete}' no se reconoce.")
        sys.exit(1)
    
    errores = []
    for nombre, funcion in paquetes_a_ejecutar:
        logger.info(f"===== INICIANDO PAQUETE: {nombre.upper()} =====")

        try:
            funcion()
            logger.info(f"===== PAQUETE {nombre.upper()} FINALIZADO OK =====")
        except Exception:
            errores.append((nombre))
            logger.error(f"Error al ejecutar el paquete '{nombre}'")

    # 3. Registro de finalización exitosa
    fin = time.time()
    tiempo_mins = (fin - inicio) / 60
    logger.info("========== RESUMEN EJECUCIÓN ==========")
    logger.info(f"Tiempo total: {tiempo_mins:.2f} mins")

    if errores:
        logger.warning(f"Paquetes con error: {', '.join(errores)}")
        # opcional: código distinto si hubo errores
        sys.exit(2)
    else:
        logger.info("Todos los paquetes se ejecutaron correctamente")
        sys.exit(0)

    print("===== EJECUCIÓN COMPLETA =====")
    print("Para más detalles, revisar los logs generados en la carpeta 'logs/'.")

if __name__ == "__main__":
    main()