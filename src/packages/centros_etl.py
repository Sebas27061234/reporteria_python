from .. import utils
from .. import logging_config
import dask.dataframe as dd
from sqlalchemy import create_engine, text
import os

logger = logging_config.configurar_logging(__name__)

def transformar_datos_centros(ddf_crudo,config):
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.
    """
    logger.info("Iniciando transformación de datos de centros.")
    print(ddf_crudo.head())
    try:
        ddf = ddf_crudo
        ddf['Suprarea'] = ddf['Suprarea'].str.split('-').str[1]
        ddf['Area'] = ddf['Area'].str.split('-').str[1]
        ddf['Division'] = ddf['Division'].str.split('-').str[1]
        ddf['Dug'] = ddf['Dug'].str.split('-').str[1]
        ddf['Cod_Oficina'] = ddf['Oficina'].str.split('-').str[0]
        ddf['Desc_Oficina'] = ddf['Oficina'].str.split('-').str[1]
        ddf['Cod_CCost'] = ddf['Centro Costo'].str.split('-').str[0]
        ddf['Desc_CCost'] = ddf['Centro Costo'].str.split('-').str[1]
        ddf['Centro-sup-1'] = ddf['Centro Sup1'].str.split('-').str[0]
        ddf['Desc-Centro-sup-1'] = ddf['Centro Sup1'].str.split('-').str[1]
        ddf['Centro-sup-2'] = ddf['Centro Sup2'].str.split('-').str[0]
        ddf['Desc-Centro-sup-2'] = ddf['Centro Sup2'].str.split('-').str[1]
        ddf = ddf.drop(columns=['Oficina', 'Centro Costo'])
        ddf = ddf.rename(columns={
            'Suprarea': 'SUPRAREA',
            'Area': 'AREA',
            'Division': 'DIVISION',
            'Dug': 'DUG',
            'Cod_Oficina': 'OFICINA',
            'Desc_Oficina': 'DESC_OFC',
            'Cod_CCost': 'CCOST',
            'Desc_CCost': 'DESC-CCOST',
            'Status': 'STATUS',
            'Centro-sup-1': 'CENT-SUP-1',
            'Desc-Centro-sup-1': 'DESC-CENT-SUP-1',
            'Centro-sup-2': 'CENT-SUP-2',
            'Desc-Centro-sup-2': 'DESC-CENT-SUP-2'
        })

        ruta_origen_centcerr = os.path.join(config['ruta_origen'], 'CENTROS CERRADOS.csv')
        logger.info("Leyendo archivo CENTROS CERRADOS para determinar estados de centros.")
        ddf_cencer = dd.read_csv(ruta_origen_centcerr, sep=';',  dtype=str, usecols=['COD CERRADO', 'BAJA CONTABLE']) #encoding='cp1252',
        ddf_cencer['COD CERRADO'] = ('0000' + ddf_cencer['COD CERRADO']).str[-4:]
        print(ddf_cencer.head())
        print(ddf.head())
        ddf = ddf.merge(
            ddf_cencer, 
            left_on='OFICINA', 
            right_on='COD CERRADO', 
            how='left'
        )

        ddf['STATUS'] = 'Activo'  # Valor por defecto

        ddf['STATUS'] = ddf['STATUS'].where(
            ddf['COD CERRADO'].isna(),
            ddf['BAJA CONTABLE'].map({'Pendiente': 'Pendiente', 'SI': 'Cerrado'},meta=('BAJA CONTABLE', 'object')).fillna('Activo')
        )

        # 5. Limpieza final: eliminar columnas auxiliares del cruce
        ddf = ddf.drop(columns=['COD CERRADO', 'BAJA CONTABLE'])
        logger.info("Transformación de datos de centros completada.")
        return ddf
    except Exception:
        logger.exception("Error durante la transformación de datos de centros.")
        raise

def limpiar_y_cargar_sql(uri_string, nombre_tabla):
    # 1. Crear un motor temporal para el borrado
    logger.info(f"Limpieza de la tabla {nombre_tabla} en SQL SERVER.")
    engine = create_engine(uri_string)
    
    try:
        with engine.connect() as conn:
            conn.execute(text(f"TRUNCATE TABLE {nombre_tabla}"))
            conn.commit() 
        logger.info(f"Limpieza de la tabla {nombre_tabla} completada.")

    except Exception:
        logger.exception("Error en el proceso de carga a SQL.")
        raise
    finally:
        engine.dispose()

def run(config, fecha_contable):
    """
    Orquesta el proceso ETL completo para el paquete Centros.
    """
    print("===== EJECUTANDO PAQUETE: Centros =====")
    logger.info("===== EJECUTANDO PAQUETE: Centros =====")
    conf_centros = config['centros']
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo = conf_centros['archivo_origen_txt'].format(mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_origen_centros = os.path.join(conf_centros['ruta_origen'], nombre_archivo)

    # 2. Verificar si el archivo de origen existe y tiene datos
    if not utils.archivo_tiene_datos(ruta_origen_centros):
        logger.warning(f"El archivo '{nombre_archivo}' está vacío o no existe. Saltando proceso.")
        return
    # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
    logger.info("Preparando entorno de reporte para centros.")
    archivo_destino = conf_centros['archivo_destino'].format(aaaa=fecha_contable.strftime('%Y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_destino_excel = utils.preparar_entorno_reporte(logger,config, 'centros', fecha_contable, nombre_archivo, archivo_destino, False)
    
    # 4. Leer los datos del archivo de texto de ancho fijo
    logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_centros}")
    ddf_crudo = dd.read_csv(
        
        ruta_origen_centros,
        sep=conf_centros['sep_origen'],
        #encoding='cp1252',
        dtype=str,
        # npartitions puede ser útil si el archivo es grande, sino Dask puede usar uno por defecto.
    )
    
    # 5. Aplicar las transformaciones de negocio
    ddf_transformado = transformar_datos_centros(ddf_crudo,conf_centros)
    ddf_final = ddf_transformado[['SUPRAREA','AREA','DIVISION','DUG','OFICINA','DESC_OFC','CCOST','DESC-CCOST','STATUS','CENT-SUP-1','DESC-CENT-SUP-1','CENT-SUP-2','DESC-CENT-SUP-2']]
    logger.info("Iniciando carga a SQL SERVER.")

    # 6. Cargar datos al servidor de sql
    driver = "ODBC+Driver+17+for+SQL+Server"
    uri = f"mssql+pyodbc://{config['database']['reports']['server']}/{config['database']['reports']['base_datos']}?driver={driver}&trusted_connection=yes"
    limpiar_y_cargar_sql(uri, conf_centros['database_table'])

    ddf_final.to_sql(
        conf_centros['database_table'],
        uri=uri,
        if_exists='append',
        index=False,
        parallel= True,
        chunksize=1000
    )

    print("===== PAQUETE: Centros FINALIZADO =====")
    logger.info("===== PAQUETE: Centros FINALIZADO =====")