from .. import utils
from .. import excel_handler
import dask.dataframe as dd
import os

def transformar_datos_pc(ddf_crudo):
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.

    Toma un Dask DataFrame (ddf_crudo) y devuelve un Dask DataFrame.
    """
    ddf = ddf_crudo
    ddf['COD CTA'] = ddf['COD CTA'].str.strip()
    ddf['INT'] = ddf['INT'].str.strip()
    return ddf

def run(config, fecha_contable):
    """
    Orquesta el proceso ETL completo para el paquete QH80.
    """
    print("\n--- EJECUTANDO PAQUETE: QH80 ---")
    conf_pc = config['qh80']
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo = conf_pc['archivo_origen_txt'].format(mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_origen_pc = os.path.join(config['rutas']['origen'], nombre_archivo)

    # 2. Verificar si el archivo de origen existe y tiene datos
    if utils.archivo_tiene_datos(ruta_origen_pc):
        # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        archivo_destino = conf_pc['archivo_destino']
        ruta_destino_excel = utils.preparar_entorno_reporte(config, 'qh80', fecha_contable, nombre_archivo, archivo_destino, False)
        
        # 4. Leer los datos del archivo de texto de ancho fijo
        colspecs = [(spec[0], spec[1]) for spec in conf_pc['colspecs']]
        colnames = [spec[2] for spec in conf_pc['colspecs']]
        ddf_crudo = dd.read_fwf(
            ruta_origen_pc,
            encoding='cp1252',
            colspecs=colspecs, 
            names=colnames, 
            dtype=str, 
            header=None,
            # npartitions=4 
        )
        
        # 5. Aplicar las transformaciones de negocio
        ddf_transformado = transformar_datos_pc(ddf_crudo)

        # 6. Seleccionar y reordenar las columnas finales
        ddf_final  = ddf_transformado[conf_pc['columnas_a_pegar']]

        dd_final = dd.from_pandas(ddf_final.compute(), npartitions=1)
        dd_final.to_csv('./temp/qh.csv', sep='|', index=False, single_file=True)

        # 7. Computar el resultado y convertirlo a un DataFrame de Pandas.
        df_final = ddf_final.compute()

        # 8. Generar el reporte final en Excel
        excel_handler.generar_reporte_excel(
            df_final,
            ruta_destino_excel,
            config,
            'qh80',
            fecha_contable
        )
    else:
        print(f"El archivo '{nombre_archivo}' está vacío o no existe. Saltando proceso.")

    print("--- PAQUETE: QH80 FINALIZADO ---")