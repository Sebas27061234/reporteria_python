from .. import utils
from .. import logging_config
from .. import excel_handler
from .. import upload_drive
from datetime import timedelta
import dask.dataframe as dd
import pandas as pd
import numpy as np
import os
import shutil
import dask
import xlwings as xw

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
    logger.info("Iniciando transformación de datos de saldos diarios x ofc me.")
    try:
        ddf = ddf_crudo
        ddf = ddf[['F_CONT','F_PROC','CTA','DESCR_CTA','OFC','DESCR_OFC','S_ANTERIOR','DEBE','HABER','S_ACTUAL','IND_U','T_APUN','C_GEST','C_CON','F_16','CEP','C_RESP','MON_ORIGEN']]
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
        ddf_planctas = ddf_planctas[['Cod Cta','Cloap A','C Resp']]
        ddf_planctas['CTA'] = ddf_planctas['Cod Cta'].str.strip()
        ddf_planctas['Cloap A'] = ddf_planctas['Cloap A'].mask(ddf_planctas['Cod Cta'].str.strip() == "", "")
        ddf_planctas['C Resp'] = ddf_planctas['C Resp'].str.strip()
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
        ddf_saldos['F16'] = ddf_saldos['F_16']
        ddf_saldos['CTA'] = ddf_saldos['CTA'].replace(r'^\s*$', np.nan, regex=True)
        ddf_saldos['OFC'] = ddf_saldos['OFC'].replace(r'^\s*$', np.nan, regex=True)
        ddf_saldos = ddf_saldos.sort_values(by=['CTA','OFC'],ascending=True, na_position='first')
        logger.info("Transformación de datos de saldos diarios x ofc me completada.")
        return ddf_saldos
    except Exception:
        logger.exception("Error durante la transformación de datos de saldos diarios x ofc me.")
        raise

def prepara_data_correo(ddf_saldos_me_in,ddf_saldos_mn_in,fecha_correo, config):
    """
    Prepara la información necesaria para el envío de correos.
    """
    logger.info("Preparando data de saldos diarios x ofc me.")
    try:
        archivo_destino_me = config['saldos_ofc_me']['archivo_correo_me'].format(dd=fecha_correo.strftime('%d'),mm=fecha_correo.strftime('%m'),aaaa=fecha_correo.strftime('%Y'))
        archivo_destino_mn = config['saldos_ofc_mn']['archivo_correo_mn'].format(dd=fecha_correo.strftime('%d'),mm=fecha_correo.strftime('%m'),aaaa=fecha_correo.strftime('%Y'))
        ruta_destino_me = os.path.join('Q:\\', archivo_destino_me)
        ruta_destino_mn = os.path.join('Q:\\', archivo_destino_mn)
        ruta_origen_me = os.path.join(config['rutas']['plantillas'], config['saldos_ofc_me']['plantilla_excel'])
        ruta_origen_mn = os.path.join(config['rutas']['plantillas'], config['saldos_ofc_mn']['plantilla_excel'])

        shutil.copy(ruta_origen_me, ruta_destino_me)
        shutil.copy(ruta_origen_mn, ruta_destino_mn)

        ddf_sald_me = ddf_saldos_me_in.copy()
        ddf_sald_mn = ddf_saldos_mn_in.copy()

        centros_cib = ['0469', '0528', '0571', '0572', '0639', '0697', '0699', '0955']

        mascara_filtro_me = (
            ddf_sald_me['OFC'].notnull() &
            ddf_sald_me['OFC'].str.strip().isin(centros_cib)
        )
        ddf_sald_me = ddf_sald_me[mascara_filtro_me]

        mascara_filtro_mn = (
            ddf_sald_mn['OFC'].notnull() &
            ddf_sald_mn['OFC'].str.strip().isin(centros_cib)
        )
        ddf_sald_mn = ddf_sald_mn[mascara_filtro_mn]

        df_sal_me = ddf_sald_me.compute()
        df_sal_me = df_sal_me.reset_index(drop=True)
        df_sal_mn = ddf_sald_mn.compute()
        df_sal_mn = df_sal_mn.reset_index(drop=True)

        with xw.App(visible=False) as app:
            # 1. Abrir el libro de destino donde se pegarán los datos
            wb_destino = app.books.open(ruta_destino_me)
            hoja_destino = wb_destino.sheets['SDMEOFCD']
            rango_completo = hoja_destino.range('A2').resize(df_sal_me.shape[0], df_sal_me.shape[1])
            rango_completo.number_format = '@'
            hoja_destino.range('A2').options(pd.DataFrame, index=False, header=False).value = df_sal_me
            wb_destino.save()
            ruta_macros = os.path.join(config['rutas']['macros'], config['saldos_ofc_me']['archivo_macro'])
            nombre_macro = config['saldos_ofc_me']['nombre_macro']
            wb_macros = app.books.open(ruta_macros)
            macro_a_ejecutar = wb_macros.macro(nombre_macro)
            nombres_params_requeridos = config['saldos_ofc_me'].get('macro_parametros', [])
            valores_disponibles = {
                'fecha': fecha_correo.strftime('%d/%m/%Y'),
                'ruta': ruta_destino_me
            }
            args_para_macro = [valores_disponibles[nombre] for nombre in nombres_params_requeridos]
            macro_a_ejecutar(*args_para_macro)
            wb_macros.close()

            wb_destino = app.books.open(ruta_destino_mn)
            hoja_destino = wb_destino.sheets['SDMNOFCD']
            rango_completo = hoja_destino.range('A2').resize(df_sal_mn.shape[0], df_sal_mn.shape[1])
            rango_completo.number_format = '@'
            hoja_destino.range('A2').options(pd.DataFrame, index=False, header=False).value = df_sal_mn
            wb_destino.save()
            ruta_macros = os.path.join(config['rutas']['macros'], config['saldos_ofc_mn']['archivo_macro'])
            nombre_macro = config['saldos_ofc_mn']['nombre_macro']
            wb_macros = app.books.open(ruta_macros)
            macro_a_ejecutar = wb_macros.macro(nombre_macro)
            nombres_params_requeridos = config['saldos_ofc_mn'].get('macro_parametros', [])
            valores_disponibles = {
                'fecha': fecha_correo.strftime('%d/%m/%Y'),
                'ruta': ruta_destino_mn
            }
            args_para_macro = [valores_disponibles[nombre] for nombre in nombres_params_requeridos]
            macro_a_ejecutar(*args_para_macro)
            wb_macros.close()
        logger.info("Data lista de saldos diarios x ofc me.")
        return ruta_destino_me, ruta_destino_mn
    except Exception:
        logger.exception("Error durante la transformación de datos de saldos diarios x ofc me.")
        raise

def run(config):
    """
    Orquesta el proceso ETL completo para el paquete Saldos x OFC ME.
    """
    print("===== EJECUTANDO PAQUETE: Saldos Diarios x OFC ME =====")
    logger.info("===== EJECUTANDO PAQUETE: Saldos Diarios x OFC ME =====")
    conf_pc = config['saldos_ofc_me']
    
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
    for i, fecha in enumerate(fechas_cont):
        es_ultimo = (i == len(fechas_cont) - 1)
        #5. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        logger.info(f"Preparando entorno de reporte para Saldos Diarios x CTA ME para la fecha {fecha.strftime('%d/%m/%Y')}.")
        if fecha < fecha_act:
            archivo_destino = conf_pc['archivo_destino_reproceso'].format(dd1=fecha.strftime('%d'),mm1=fecha.strftime('%m'),aaaa1=fecha.strftime('%Y'),dd2=fecha_act.strftime('%d'),mm2=fecha_act.strftime('%m'),aaaa2=fecha_act.strftime('%Y'))
            reporte = 'SCONTABLESR'
        else:
            archivo_destino = conf_pc['archivo_destino'].format(dd=fecha.strftime('%d'),mm=fecha.strftime('%m'),aaaa=fecha.strftime('%Y'))
            fecha_correo = fecha
            reporte = 'SCONTABLES'

        ruta_destino_excel = utils.preparar_entorno_reporte(logger, config, 'saldos_ofc_me', fecha, nombre_archivo, archivo_destino, False)
        # 6. Aplicar las transformaciones de negocio
        ddf_transformado = transformar_datos_sd(ddf_crudo, config, fecha)

        # 7. Seleccionar y reordenar las columnas finales
        ddf_final = ddf_transformado[conf_pc['columnas_a_pegar']]
        if fecha == fecha_act:
            ddf_correo_me = ddf_final            
        # 8. Computar el resultado, convertirlo a un DataFrame de Pandas y reiniciar el indice.
        df_final = ddf_final.compute()
        df_final = df_final.reset_index(drop=True)

        # 9. Generar el reporte final en Excel
        logger.info(f"Generando reporte final en Excel para Saldos Diarios x CTA ME para la fecha {fecha.strftime('%d/%m/%Y')}.")
        excel_handler.generar_reporte_excel(
            df_final,
            ruta_destino_excel,
            config,
            'saldos_ofc_me',
            fecha
        )

        # 9. Subir el archivo generado a Google Drive mediante Google Apps Script
        id, form = utils.obtener_id_formato(reporte)
        upload_drive.main(logger, 'p044069', ruta_destino_excel, id, form)

        if es_ultimo:
            logger.info(f"Enviando correo con los archivos adjuntos.")
            ddf_correo_mn = dd.read_csv('./temp/saldos_mn_correo.csv', sep='|',dtype=str)
            ruta_destino_me, ruta_destino_mn = prepara_data_correo(ddf_correo_me, ddf_correo_mn, fecha_correo, config)
            asunto = 'SALDOS DIARIOS X_OFC ' + fecha_correo.strftime('%Y-%m-%d')

            utils.enviar_correos(
                logger,
                config['database'],
                asunto,
                '<p>Estimados, <p>Por medio del presente, adjunto el archivo que detalla los <strong>saldos diarios por oficina en su divisa correspondiente.</strong><p>Saludos cordiales.<p>',
                [ruta_destino_me.replace('Q:','\\\\118.185.8.13\\db_mail'), ruta_destino_mn.replace('Q:','\\\\118.185.8.13\\db_mail')],
                ['syscontrol.adm.pe.group@bbva.com'],
                ['lluna@bbva.com','sebastian.castro.pacahuala@bbva.com'],
                ['sebastian.castro.pacahuala@bbva.com']
            )

            os.remove(ruta_destino_me)
            logger.info(f"✅ Archivo '{ruta_destino_me}' eliminado con éxito.")
            os.remove(ruta_destino_mn)
            logger.info(f"✅ Archivo '{ruta_destino_mn}' eliminado con éxito.")

    print("===== PAQUETE: Saldos Diarios x OFC ME FINALIZADO =====")
    logger.info("===== PAQUETE: Saldos Diarios x OFC ME FINALIZADO =====")