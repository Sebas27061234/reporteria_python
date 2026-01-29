from .. import utils
from .. import logging_config
from .. import excel_handler
import dask.dataframe as dd
import os

logger = logging_config.configurar_logging(__name__)

def transformar_datos_pc(ddf_crudo):
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.
    """
    logger.info("Iniciando transformación de datos de Mov Suspensos.")
    try:
        ddf = ddf_crudo
        columnas_fecha = ['IMPD', 'IMPH', 'IMPDDIV', 'IMPHDIV']
        for col in columnas_fecha:
            if col in ddf.columns:
                ddf[col] = ddf[col].str[0:13] + '.' + ddf[col].str[13:15]
        return ddf
    except Exception:
        logger.exception("Error durante la transformación de datos de Mov Suspensos.")
        raise

def run(config, fecha_contable):
    """
    Orquesta el proceso ETL completo para el paquete MovSuspensos.
    """
    print("===== EJECUTANDO PAQUETE: MovSuspensos =====")
    logger.info("===== EJECUTANDO PAQUETE: MovSuspensos =====")
    conf_pc = config['mov_suspenso']
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo = conf_pc['archivo_origen_txt'].format(aa=fecha_contable.strftime('%y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_origen_pc = os.path.join(config['rutas']['origen'], nombre_archivo)

    # 2. Verificar si el archivo de origen existe y tiene datos
    if not utils.archivo_tiene_datos(ruta_origen_pc):
        logger.warning(f"El archivo '{nombre_archivo}' está vacío o no existe. Saltando proceso.")
        return
    # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
    logger.info("Preparando entorno de reporte para Mov Suspensos.")
    archivo_destino = conf_pc['archivo_destino'].format(mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_destino_excel = utils.preparar_entorno_reporte(logger,config, 'mov_suspenso', fecha_contable, nombre_archivo, archivo_destino, False)
    
    # 4. Leer los datos del archivo de texto de ancho fijo
    logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_pc}")
    colspecs = [(spec[0], spec[1]) for spec in conf_pc['colspecs']]
    colnames = [spec[2] for spec in conf_pc['colspecs']]
    ddf_crudo = dd.read_fwf(
        ruta_origen_pc, 
        encoding='cp1252',
        colspecs=colspecs, 
        names=colnames, 
        dtype=str, 
        header=None,
        # npartitions puede ser útil si el archivo es grande, sino Dask puede usar uno por defecto.
    )
    
    # 5. Aplicar las transformaciones de negocio
    ddf_transformado = transformar_datos_pc(ddf_crudo)

    # 6. Seleccionar y reordenar las columnas finales
    ddf_final = ddf_transformado[conf_pc['columnas_a_pegar']]
    
    # 7. Computar el resultado, convertirlo a un DataFrame de Pandas y reiniciar el indice.
    df_final = ddf_final.compute()
    df_final = df_final.reset_index(drop=True)

    # 8. Generar el reporte final en Excel
    logger.info("Generando reporte final en Excel para Mov Suspensos.")
    excel_handler.generar_reporte_excel(
        df_final,
        ruta_destino_excel,
        config,
        'mov_suspenso',
        fecha_contable
    )

    print("===== PAQUETE: Mov Suspensos FINALIZADO =====")
    logger.info("===== PAQUETE: Mov Suspensos FINALIZADO =====")