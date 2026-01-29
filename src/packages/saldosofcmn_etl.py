from .. import utils
from .. import logging_config
from .. import excel_handler
from .. import upload_drive
from datetime import timedelta
import dask.dataframe as dd
import pandas as pd
import numpy as np
import os
import dask

logger = logging_config.configurar_logging(__name__)

def obtener_fechas(ddf_crudo):
    """
    Aplica las transformaciones para obtener las fechas.
    """
    logger.info("Iniciando obtención de fechas.")
    try:
        ddf = ddf_crudo
        ddf['F_CONT'] = dd.to_datetime(ddf['F_CONT'], dayfirst=True,)
        ddf['F_PROC'] = dd.to_datetime(ddf['F_PROC'], dayfirst=True,)

        ddf_copia = ddf.copy()
        valores_f_cont_lazy = ddf['F_CONT'].unique()
        valores_f_proc_lazy = ddf_copia['F_PROC'].unique()

        valores_cont, valores_proc = dask.compute(valores_f_cont_lazy, valores_f_proc_lazy)
        return valores_cont, valores_proc
    except Exception:
        logger.exception("Error durante la obtención de fechas.")
        raise

def transformar_datos_sd(ddf_crudo,config,fecha_cont):
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.
    """
    logger.info("Iniciando transformación de datos de saldos diarios x ofc mn.")
    try:
        ddf = ddf_crudo
        ddf = ddf[['C_RESP','DIV','DESC_DIV','F_CONT','F_PROC','CTA','DESCR_CTA','OFC','DESCR_OFC','S_ANTERIOR','DEBE','HABER','S_ACTUAL','IND_U','T_APU','C_GEST','C_CONS','F_16','CEPR']]
        ddf['CTA'] = ddf['CTA'].str.strip()
        ddf['OFC'] = ddf['OFC'].str.strip()
        ddf['CTA'] = ddf['CTA'].replace(r'^\s*$', np.nan, regex=True)
        ddf['OFC'] = ddf['OFC'].replace(r'^\s*$', np.nan, regex=True)
        ddf = ddf.sort_values(by=['CTA','OFC'],ascending=True, na_position='first')

        nombre_archivo = config['plan_cuentas']['archivo_origen_txt']
        ruta_origen_pc = os.path.join(config['plan_cuentas']['ruta_respaldo'], nombre_archivo)
        colspecs = [(spec[0], spec[1]) for spec in config['plan_cuentas']['colspecs']]
        colnames = [spec[2] for spec in config['plan_cuentas']['colspecs']]
        ddf_planctas = dd.read_fwf(
            ruta_origen_pc, 
            encoding='cp1252',
            colspecs=colspecs, 
            names=colnames, 
            dtype=str, 
            header=None
        )
        ddf_planctas = ddf_planctas[['Cod Cta','Cloap A','IND CIERRE','Tipo Apun']]
        ddf_planctas['CTA'] = ddf_planctas['Cod Cta'].str.strip()
        ddf_planctas['Cloap A'] = ddf_planctas['Cloap A'].mask(ddf_planctas['Cod Cta'].str.strip() == "", "")
        ddf_planctas['IND CIERRE'] = ddf_planctas['IND CIERRE'].str.strip()
        ddf_planctas['Tipo Apun'] = ddf_planctas['Tipo Apun'].str.strip()
        ddf_planctas['CTA'] = ddf_planctas['CTA'].replace(r'^\s*$', np.nan, regex=True)
        ddf_planctas = ddf_planctas.sort_values(by='CTA',ascending=True, na_position='first')

        ddf_qh = dd.read_csv('./temp/qh.csv', sep='|',dtype=str)
        ddf_qh['CTA'] = ddf_qh['COD CTA'].str.lstrip()
        ddf_qh = ddf_qh[['CTA','INT']]
        ddf_qh['CTA'] = ddf_qh['CTA'].replace(r'^\s*$', np.nan, regex=True)
        ddf_qh = ddf_qh.sort_values(by='CTA',ascending=True, na_position='first')

        ddf_prev = dd.merge(ddf,ddf_qh,on='CTA',how='left')
        ddf_merge = dd.merge(ddf_prev,ddf_planctas,on='CTA',how='left')
        ddf_merge['F_CONT'] = dd.to_datetime(ddf_merge['F_CONT'], dayfirst=True,)
        if isinstance(fecha_cont, str):
            fecha_cont = pd.to_datetime(fecha_cont, dayfirst=True,)
        ddf_saldos = ddf_merge[ddf_merge['F_CONT'] == fecha_cont]
        ddf_saldos = ddf_saldos[['F_CONT','CTA','DESCR_CTA','S_ANTERIOR','DEBE','HABER','S_ACTUAL','IND_U','T_APU','C_GEST','C_CONS','F_16','DIV','INT','Cloap A','DESC_DIV','OFC','DESCR_OFC','CEPR','C_RESP','IND CIERRE','Tipo Apun']]
        ddf_saldos['F16'] = ddf_saldos['F_16']
        ddf_saldos['IND_CIERRE'] = ddf_saldos['IND CIERRE']
        ddf_saldos['TIPO_APUN'] = ddf_saldos['Tipo Apun']
        ddf_saldos['CTA'] = ddf_saldos['CTA'].replace(r'^\s*$', np.nan, regex=True)
        ddf_saldos = ddf_saldos.sort_values(by='CTA',ascending=True, na_position='first')
        logger.info("Transformación de datos de saldos diarios x ofc mn completada.")
        return ddf_saldos
    except Exception:
        logger.exception("Error durante la transformación de datos de saldos diarios x ofc mn.")
        raise

def run(config):
    """
    Orquesta el proceso ETL completo para el paquete Saldos x OFC MN.
    """
    print("===== EJECUTANDO PAQUETE: Saldos Diarios x OFC MN =====")
    logger.info("===== EJECUTANDO PAQUETE: Saldos Diarios x OFC MN =====")
    conf_pc = config['saldos_ofc_mn']
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo = conf_pc['archivo_origen_txt']
    ruta_origen_pc = os.path.join(config['rutas']['origen'], nombre_archivo)

    # 2. Verificar si el archivo de origen existe y tiene datos
    if not utils.archivo_tiene_datos(ruta_origen_pc):
        logger.warning(f"El archivo '{nombre_archivo}' está vacío o no existe. Saltando proceso.")
        return
    # 3. Leer los datos del archivo de texto de ancho fijo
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
        npartitions=4  # puede ser útil si el archivo es grande, sino Dask puede usar uno por defecto.
    )

    # 4. Obtener las fechas de proceso y contable
    fecha_cont, fecha_proc = obtener_fechas(ddf_crudo)
    fechas_cont = pd.to_datetime(fecha_cont, dayfirst=True,)
    fecha_act = pd.to_datetime(fecha_proc.iloc[0], dayfirst=True,) - timedelta(days=1)
    for fecha in fechas_cont:
        #5. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        logger.info(f"Preparando entorno de reporte para Saldos Diarios x OFC MN para la fecha {fecha.strftime('%d/%m/%Y')}.")
        if fecha < fecha_act:
            archivo_destino = conf_pc['archivo_destino_reproceso'].format(dd1=fecha.strftime('%d'),mm1=fecha.strftime('%m'),aaaa1=fecha.strftime('%Y'),dd2=fecha_act.strftime('%d'),mm2=fecha_act.strftime('%m'),aaaa2=fecha_act.strftime('%Y'))
            reporte = 'SCONTABLESR'
        else:
            archivo_destino = conf_pc['archivo_destino'].format(dd=fecha.strftime('%d'),mm=fecha.strftime('%m'),aaaa=fecha.strftime('%Y'))
            reporte = 'SCONTABLES'
        
        ruta_destino_excel = utils.preparar_entorno_reporte(logger, config, 'saldos_ofc_mn', fecha, nombre_archivo, archivo_destino, False)
        # 6. Aplicar las transformaciones de negocio
        ddf_transformado = transformar_datos_sd(ddf_crudo, config, fecha)

        # 7. Seleccionar y reordenar las columnas finales
        ddf_final = ddf_transformado[conf_pc['columnas_a_pegar']]

        if fecha == fecha_act:
            logger.info(f"Generando archivo CSV para correo de Saldos Diarios x OFC MN para la fecha {fecha.strftime('%d/%m/%Y')}.")
            ddf_correo = ddf_final.compute()
            dd_final = dd.from_pandas(ddf_correo, npartitions=1)
            dd_final.to_csv('./temp/saldos_mn_correo.csv', sep='|', index=False, single_file=True)
        
        # 8. Computar el resultado, convertirlo a un DataFrame de Pandas y reiniciar el indice.
        df_final = ddf_final.compute()
        df_final = df_final.reset_index(drop=True)

        # 9. Generar el reporte final en Excel
        logger.info(f"Generando reporte final en Excel para Saldos Diarios x OFC MN para la fecha {fecha.strftime('%d/%m/%Y')}.")
        excel_handler.generar_reporte_excel(
            df_final,
            ruta_destino_excel,
            config,
            'saldos_ofc_mn',
            fecha
        )

        # 9. Subir el archivo generado a Google Drive mediante Google Apps Script
        id, form = utils.obtener_id_formato(reporte)
        upload_drive.main(logger, 'p044069', ruta_destino_excel, id, form)

    print("===== PAQUETE: Saldos Diarios x OFC MN FINALIZADO =====")
    logger.info("===== PAQUETE: Saldos Diarios x OFC MN FINALIZADO =====")