import argparse
import time
import sys
from . import utils
from .packages import centros_etl,plan_cuentas_etl,qh80_etl,movsuspenso_etl,scr_etl,saldosctamn_etl,saldosctame_etl,saldosofcmn_etl,saldosofcme_etl

#python -m  src.main all
def main():
    # 1. Inicialización de Logger y Argumentos
    logger = utils.setup_logging()
    parser = argparse.ArgumentParser(description="Orquestador de procesos ETL.")
    parser.add_argument('nombre_paquete', help="El nombre del paquete a ejecutar")
    args = parser.parse_args()

    try:
        logger.info(f"--- Iniciando Orquestador: Paquete '{args.nombre_paquete}' ---")

        # Carga de recursos iniciales
        config = utils.cargar_configuracion()
        fecha_contable = utils.calcular_fecha_contable()

        # --- DICCIONARIO DE MAPEO ---
        # Definimos qué función ejecutar para cada argumento.
        # Lambda se usa para pasar parámetros sin ejecutar la función inmediatamente.
        paquetes = {
            #'centros':      lambda: centros_etl.run(config, fecha_contable),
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

        if args.nombre_paquete == 'all':
            # Ejecuta todos los valores del diccionario uno por uno
            for nombre, funcion in paquetes.items():
                logger.info(f"Ejecutando sub-proceso: {nombre}")
                funcion()

        elif args.nombre_paquete == 'saldos':
            # Ejecuta solo los relacionados a saldos
            paquetes['salctamn']()
            paquetes['salctame']()
            paquetes['salofcmn']()
            paquetes['salofcme']()
        
        elif args.nombre_paquete in paquetes:
            # Ejecuta el paquete específico buscándolo en el diccionario
            paquetes[args.nombre_paquete]()

        else:
            logger.warning(f"El paquete '{args.nombre_paquete}' no se reconoce.")
            return
        
        # 3. Registro de finalización exitosa
        fin = time.time()
        tiempo_mins = (fin - inicio) / 60
        logger.info(f"Ejecución exitosa. Tiempo transcurrido: {tiempo_mins:.2f} mins.")
    except Exception as e:
        # Este bloque captura cualquier error en cualquier paquete
        logger.error(f"CRÍTICO: Falló la ejecución del paquete '{args.nombre_paquete}'")
        logger.error(f"Mensaje de error: {str(e)}", exc_info=True)
        # Aquí podrías llamar a: utils.enviar_correo_error(args.nombre_paquete, str(e))
        sys.exit(1) # Finaliza con código de error para el sistema operativo    

if __name__ == "__main__":
    main()