from .. import utils
from .. import excel_handler
import dask.dataframe as dd
from sqlalchemy import create_engine, text
import os
import numpy as np

def transformar_datos_centros(ddf_crudo,config):
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.
    """
    ddf = ddf_crudo
    ddf['Suprarea'] = ddf['Suprarea'].str.split('-').str[1]
    ddf['Area'] = ddf['Area'].str.split('-').str[1]
    ddf['Division'] = ddf['Division'].str.split('-').str[1]
    ddf['Dug'] = ddf['Dug'].str.split('-').str[1]
    ddf['Cod_Oficina'] = ddf['Oficina'].str.split('-').str[0]
    ddf['Desc_Oficina'] = ddf['Oficina'].str.split('-').str[1]
    ddf['Cod_CCost'] = ddf['Centro Costo'].str.split('-').str[0]
    ddf['Desc_CCost'] = ddf['Centro Costo'].str.split('-').str[1]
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
        'Status': 'STATUS'
    })

    ruta_origen_centcerr = os.path.join(config['ruta_origen'], 'CENTROS CERRADOS.csv')
    ddf_cencer = dd.read_csv(ruta_origen_centcerr, sep=';', dtype=str)

    ddf = ddf.merge(
        ddf_cencer[['COD CERRADO', 'BAJA CONTABLE']], 
        left_on='OFICINA', 
        right_on='COD CERRADO', 
        how='left'
    )

    def calcular_status(df):
        condiciones = [
            df['COD CERRADO'].isna(),                         # No está en el archivo
            (df['COD CERRADO'].notna()) & (df['BAJA CONTABLE'] == 'Pendiente'),
            (df['COD CERRADO'].notna()) & (df['BAJA CONTABLE'] == 'SI')
        ]
        resultados = ['Activo', 'Pendiente', 'Cerrado']
        
        # np.select aplica las condiciones en orden y asigna el resultado
        return np.select(condiciones, resultados, default='Activo')

    # Aplicamos la lógica a nivel de partición para mayor velocidad
    ddf['STATUS'] = ddf.map_partitions(calcular_status)

    # 5. Limpieza final: eliminar columnas auxiliares del cruce
    ddf = ddf.drop(columns=['COD CERRADO', 'BAJA CONTABLE'])
    return ddf

def limpiar_y_cargar_sql(uri_string, nombre_tabla):
    # 1. Crear un motor temporal para el borrado
    engine = create_engine(uri_string)
    
    try:
        with engine.connect() as conn:
            # Usamos TRUNCATE para un borrado rápido y limpio
            conn.execute(text(f"TRUNCATE TABLE {nombre_tabla}"))
            # Importante: Algunas versiones requieren commit explícito
            conn.commit() 

    except Exception as e:
        print(f"Error en el proceso de carga a SQL: {e}")
        raise e
    finally:
        engine.dispose()

def run(config, fecha_contable):
    """
    Orquesta el proceso ETL completo para el paquete Centros.
    """
    print("\n--- EJECUTANDO PAQUETE: Centros ---")
    conf_centros = config['centros']
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo = conf_centros['archivo_origen_txt'].format(mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_origen_centros = os.path.join(conf_centros['ruta_origen'], nombre_archivo)

    # 2. Verificar si el archivo de origen existe y tiene datos
    if utils.archivo_tiene_datos(ruta_origen_centros):
        # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        archivo_destino = conf_centros['archivo_destino'].format(aaaa=fecha_contable.strftime('%Y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
        ruta_destino_excel = utils.preparar_entorno_reporte(config, 'centros', fecha_contable, nombre_archivo, archivo_destino, False)
        
        # 4. Leer los datos del archivo de texto de ancho fijo
        ddf_crudo = dd.read_csv(
            ruta_origen_centros,
            sep=conf_centros['sep_origen'],
            encoding='cp1252',
            dtype=str,
            # npartitions puede ser útil si el archivo es grande, sino Dask puede usar uno por defecto.
        )
        
        # 5. Aplicar las transformaciones de negocio
        ddf_transformado = transformar_datos_centros(ddf_crudo,conf_centros)
        ddf_final = ddf_transformado[['SUPRAREA','AREA','DIVISION','DUG','OFICINA','DESC_OFC','CCOST','DESC-CCOST','STATUS']]
        print(ddf_final.head())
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
        
    else:
        print(f"El archivo '{nombre_archivo}' está vacío o no existe. Saltando proceso.")

    print("--- PAQUETE: Centros FINALIZADO ---")