from .. import utils
from .. import excel_handler
import dask.dataframe as dd
import os

def transformar_datos_pc(ddf_crudo):
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.
    """
    ddf = ddf_crudo
    ddf = ddf.sort_values(by='Cod Cta', ascending=True,na_position='first')
    columnas_fecha = ['F ALTA', 'F BAJA', 'F U MOD']
    for col in columnas_fecha:
        if col in ddf.columns:
            ddf[col] = ddf[col].str.replace('-', '/')
    return ddf

def run(config, fecha_contable):
    """
    Orquesta el proceso ETL completo para el paquete Plan de Cuentas.
    """
    print("\n--- EJECUTANDO PAQUETE: Plan de Cuentas ---")
    conf_pc = config['plan_cuentas']
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo = conf_pc['archivo_origen_txt']
    ruta_origen_pc = os.path.join(config['rutas']['origen'], nombre_archivo)

    # 2. Verificar si el archivo de origen existe y tiene datos
    if utils.archivo_tiene_datos(ruta_origen_pc):
        # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        archivo_destino = conf_pc['archivo_destino'].format(aaaa=fecha_contable.strftime('%Y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
        ruta_destino_excel = utils.preparar_entorno_reporte(config, 'plan_cuentas', fecha_contable, nombre_archivo, archivo_destino, True)
        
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
        excel_handler.generar_reporte_excel(
            df_final,
            ruta_destino_excel,
            config,
            'plan_cuentas',
            fecha_contable
        )
    else:
        print(f"El archivo '{nombre_archivo}' está vacío o no existe. Saltando proceso.")

    print("--- PAQUETE: Plan de Cuentas FINALIZADO ---")