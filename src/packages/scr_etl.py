from .. import utils
from .. import logging_config
from .. import excel_handler
from .. import upload_drive
import dask
import dask.dataframe as dd
import dask.bag as db
import os

logger = logging_config.configurar_logging(__name__)

def transformar_datos_s(ddf_crudo_1, ddf_crudo_2, ruta_destino_excel: str = '') -> dd.DataFrame:
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.

    Toma un Dask DataFrame (ddf_crudo) y devuelve un Dask DataFrame.
    """
    logger.info("Iniciando transformación de datos de suspensos.")
    try:
        ddf_1 = ddf_crudo_1
        ddf_2 = ddf_crudo_2

        ddf_2 = ddf_2.persist()
        for col in ddf_2.columns:
            ddf_2[col] = ddf_2[col].str.strip()
            ddf_2[col] = ddf_2[col].fillna('')
        columnas_fecha = ['IMPD', 'IMPH', 'IMPDDIV', 'IMPHDIV']
        for col in columnas_fecha:
            if col in ddf_2.columns:
                ddf_2[col] = ddf_2[col].str[0:13] + '.' + ddf_2[col].str[13:15]
        for col in columnas_fecha:
            if col in ddf_2.columns:
                ddf_2[col] = ddf_2[col].astype(float)
        ddf_2['NUMOD'] = dd.to_numeric(ddf_2['NUMOD'], errors='coerce')
        ddf_2['NUMOH'] = dd.to_numeric(ddf_2['NUMOH'], errors='coerce')

        ddf_movsus = ddf_2
        for col in ddf_movsus.columns:
            if col in columnas_fecha:
                ddf_movsus[col] = ddf_movsus[col].astype(float)
            else:
                ddf_movsus[col] = ddf_movsus[col].astype(str)
        ddf_2['CONCAT'] = ddf_2['CLVINT'] + ddf_2['CEDESTIN'] + ddf_2['INDCORR'] + ddf_2['DIVISA'].mask(ddf_2['DIVISA'] == "PEN", '') + ddf_2[columnas_fecha].sum(axis=1).astype('string').fillna('')
        conteo_desde_cero = ddf_2.groupby('CONCAT').cumcount()
        ddf_2['rowrank'] = conteo_desde_cero + 1
        ddf_2['CLAVE'] = ddf_2['CONCAT'] + ddf_2['rowrank'].astype('string').fillna('')
        columnas_fin_2 = ['MOROSIDAD','CTAAPLID','CLAVE']
        ddf_2_slim = ddf_2[columnas_fin_2]

        ddf_1 = ddf_1.persist()
        ddf_cuerpo = ddf_1[ddf_1['A'].str.strip() == 'S']
        ddf_sobra1 = ddf_1[ddf_1['A'].str.strip() == '-']
        ddf_sobra2 = ddf_1[ddf_1['A'].str.strip() == 'A']
        ddf_sobra3 = ddf_1[ddf_1['A'].str.strip() == '']
        categorias_conocidas = ['S', '-', 'A', '']
        ddf_cabeza = ddf_1[~ddf_1['A'].str.strip().isin(categorias_conocidas)]
        ddf_cabeza['A'] = ddf_cabeza['A'].astype(str)
        ddf_cabeza['DESCRIPCION_1'] = ddf_cabeza['DESCRIPCION_1'].astype(str)
        ddf_cabeza['DESCRIPCION_2'] = ddf_cabeza['DESCRIPCION_2'].astype(str)
        ddf_cabeza = ddf_cabeza.assign(
            descripcion = ddf_cabeza['A'] + ddf_cabeza['DESCRIPCION_1'] + ddf_cabeza['DESCRIPCION_2'],
            DESCRIPCION_1 = ''
        )
        df_cabeza = ddf_cabeza.compute()
        excel_handler.pegar_cabeceras_excel(df_cabeza, ruta_destino_excel, 'Suspenso')

        columnas_num = ['DEBE', 'HABER', 'DEBE - DIV', 'HABER - DIV']
        for col in ddf_cuerpo.columns:
            ddf_cuerpo[col] = ddf_cuerpo[col].str.strip()

        for col in columnas_num:
            if col in ddf_cuerpo.columns:
                ddf_cuerpo[col] = ddf_cuerpo[col].str.replace(',', '')
                ddf_cuerpo[col] = ddf_cuerpo[col].astype(float)
        ddf_cuerpo['CONCAT'] = ddf_cuerpo['INT'] + ddf_cuerpo['DEST.'] + ddf_cuerpo['CORR.'] + ddf_cuerpo['DIV.'] + ddf_cuerpo[columnas_num].sum(axis=1).astype('string').fillna('')
        ddf_cuerpo = ddf_cuerpo.sort_values(by='CONCAT')
        conteo_desde_cero = ddf_cuerpo.groupby('CONCAT').cumcount()
        ddf_cuerpo['rowrank'] = conteo_desde_cero + 1
        ddf_cuerpo['CLAVE'] = ddf_cuerpo['CONCAT'] + ddf_cuerpo['rowrank'].astype('string').fillna('')
        ddf_cuerpo = ddf_cuerpo.sort_values(by='CLAVE')
        columnas_fin_cuerpo = ['A','DESCRIPCION_1','DESCRIPCION_2','INT','F.CONTAB','ORIGEN','DEST.','OPER.','CORR.','DIV.','o','DEBE','HABER','DEBE - DIV','HABER - DIV','PROD','SUBPROD','GAR','TPLZ','PLZ','SUBS','BE','CNAE','EMP','AMB','MOR','INV','OP','COD','DIV','CTA2','CLAVE']
        ddf_cuerpo_slim = ddf_cuerpo[columnas_fin_cuerpo]

        ddf_susp = dd.merge(ddf_cuerpo_slim,ddf_2_slim,on='CLAVE',how='left')
        ddf_susp['F.CONTAB'] = ddf_susp['F.CONTAB'].str[6:8] + '/' + ddf_susp['F.CONTAB'].str[4:6] + '/' + ddf_susp['F.CONTAB'].str[0:4]
        columnas_a_borrar = ['CLAVE', 'MOROSIDAD']
        ddf_susp = ddf_susp.drop(columns=columnas_a_borrar)
        ddf_susp = ddf_susp.sort_values(by=['INT','DIV.','DESCRIPCION_1','CTAAPLID','DESCRIPCION_2'])
        ddf_susp['-'] = ''

        logger.info("Transformación de datos de suspensos completada.")
        return ddf_movsus, ddf_susp
    except Exception:
        logger.exception("Error durante la transformación de datos de suspensos.")
        raise

def transformar_datos_c(ddf_crudo_1, ruta_destino_excel: str = '') -> dd.DataFrame:
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.

    Toma un Dask DataFrame (ddf_crudo) y devuelve un Dask DataFrame.
    """
    logger.info("Iniciando transformación de datos de compensaciones.")
    try:
        ddf_1 = ddf_crudo_1

        #Transformaciones de suspensos
        ddf_1 = ddf_1.persist()
        ddf_cuerpo = ddf_1[ddf_1['A'].str.strip() == 'C']
        ddf_sobra1 = ddf_1[ddf_1['A'].str.strip() == '-']
        ddf_sobra2 = ddf_1[ddf_1['A'].str.strip() == 'A']
        ddf_sobra3 = ddf_1[ddf_1['A'].str.strip() == '']
        categorias_conocidas = ['C', '-', 'A', '']
        ddf_cabeza = ddf_1[~ddf_1['A'].str.strip().isin(categorias_conocidas)]
        ddf_cabeza['A'] = ddf_cabeza['A'].astype(str)
        ddf_cabeza['DESCRIPCION_1'] = ddf_cabeza['DESCRIPCION_1'].astype(str)
        ddf_cabeza['DESCRIPCION_2'] = ddf_cabeza['DESCRIPCION_2'].astype(str)
        ddf_cabeza = ddf_cabeza.assign(
            descripcion = ddf_cabeza['A'] + ddf_cabeza['DESCRIPCION_1'] + ddf_cabeza['DESCRIPCION_2'],
            DESCRIPCION_1 = ''
        )
        df_cabeza = ddf_cabeza.compute()
        excel_handler.pegar_cabeceras_excel(df_cabeza, ruta_destino_excel, 'Compensación')

        columnas_num = ['DEBE', 'HABER', 'DEBE - DIV', 'HABER - DIV']
        for col in ddf_cuerpo.columns:
            ddf_cuerpo[col] = ddf_cuerpo[col].str.strip()

        for col in columnas_num:
            if col in ddf_cuerpo.columns:
                ddf_cuerpo[col] = ddf_cuerpo[col].str.replace(',', '')
                ddf_cuerpo[col] = dd.to_numeric(ddf_cuerpo[col], errors='coerce')
        ddf_cuerpo = ddf_cuerpo.assign(
            DESCRIPCION = ddf_cuerpo['DESCRIPCION_1'] + ddf_cuerpo['DESCRIPCION_2'],
            CTA = ddf_cuerpo['o'],
            o = ''
        )

        for col in ddf_cuerpo.columns:
            ddf_cuerpo[col] = ddf_cuerpo[col].astype(str)
        columnas_fin_cuerpo = ['A','DESCRIPCION','INT','F.CONTAB','ORIGEN','DEST.','OPER.','CORR.','o','CTA','o2','DIV.','DEBE','HABER','DEBE - DIV','HABER - DIV','PROD','SUBPROD','GAR','TPLZ','PLZ','SUBS','BE','CNAE','EMP','AMB','MOR','INV','OP','COD','DIV','CTA2']
        ddf_cuerpo_slim = ddf_cuerpo[columnas_fin_cuerpo]

        ddf_comp = ddf_cuerpo_slim
        ddf_comp['-'] = ''

        logger.info("Transformación de datos de compensaciones completada.")
        return ddf_comp
    except Exception:
        logger.exception("Error durante la transformación de datos de compensaciones.")
        raise

def transformar_datos_r(ddf_crudo_1, ddf_crudo_2, ruta_destino_excel: str = '') -> dd.DataFrame:
    """
    Aplica las transformaciones de negocio: ordenamiento y reemplazo de guiones.

    Toma un Dask DataFrame (ddf_crudo) y devuelve un Dask DataFrame.
    """
    logger.info("Iniciando transformación de datos de rechazos.")
    try:
        ddf_1 = ddf_crudo_1
        ddf_2 = ddf_crudo_2

        #Transformaciones de rechazos
        ddf_1 = ddf_1.persist()
        ddf_cuerpo = ddf_1[(ddf_1['A'].str.strip() == 'R') & ((ddf_1['DEBE'].str.strip() != "0.00") | (ddf_1['HABER'].str.strip() != "0.00") | (ddf_1['DEBE - DIV'].str.strip() != "0.00") | (ddf_1['HABER - DIV'].str.strip() != "0.00"))]
        ddf_sobra1 = ddf_1[ddf_1['A'].str.strip() == '-']
        ddf_sobra2 = ddf_1[ddf_1['A'].str.strip() == 'A']
        ddf_sobra3 = ddf_1[ddf_1['A'].str.strip() == 'R']
        ddf_sobra4 = ddf_1[ddf_1['A'].str.strip() == '']
        categorias_conocidas = ['R', '-', 'A', '']
        ddf_cabeza = ddf_1[~ddf_1['A'].str.strip().isin(categorias_conocidas)]
        ddf_cabeza['A'] = ddf_cabeza['A'].astype(str)
        ddf_cabeza['DESCRIPCION_1'] = ddf_cabeza['DESCRIPCION_1'].astype(str)
        ddf_cabeza['DESCRIPCION_2'] = ddf_cabeza['DESCRIPCION_2'].astype(str)
        ddf_cabeza = ddf_cabeza.assign(
            descripcion = ddf_cabeza['A'] + ddf_cabeza['DESCRIPCION_1'] + ddf_cabeza['DESCRIPCION_2'],
            DESCRIPCION_1 = ''
        )
        df_cabeza = ddf_cabeza.compute()
        excel_handler.pegar_cabeceras_excel(df_cabeza, ruta_destino_excel, 'Rechazos')

        columnas_num = ['DEBE', 'HABER', 'DEBE - DIV', 'HABER - DIV']
        for col in ddf_cuerpo.columns:
            ddf_cuerpo[col] = ddf_cuerpo[col].str.strip()

        for col in columnas_num:
            if col in ddf_cuerpo.columns:
                ddf_cuerpo[col] = ddf_cuerpo[col].str.replace(',', '')
                ddf_cuerpo[col] = dd.to_numeric(ddf_cuerpo[col], errors='coerce')
        ddf_cuerpo = ddf_cuerpo.assign(
            DESCRIPCION = ddf_cuerpo['DESCRIPCION_1'] + ddf_cuerpo['DESCRIPCION_2'],
            LLAVE = ddf_cuerpo['INT'] + ddf_cuerpo['PROD'] + ddf_cuerpo['SUBPROD'] + ddf_cuerpo['GAR'] + ddf_cuerpo['TPLZ'] + ddf_cuerpo['PLZ'] + ddf_cuerpo['SUBS'] + ddf_cuerpo['BE'] + ddf_cuerpo['CNAE'] + ddf_cuerpo['EMP'] + ddf_cuerpo['AMB'] + ddf_cuerpo['MOR'] + ddf_cuerpo['INV'] + ddf_cuerpo['OP'] + ddf_cuerpo['COD'] +  ddf_cuerpo['DIV'].str.replace('-','') + ddf_cuerpo['CTA2']
        )
        ddf_cuerpo['LLAVE'] = ddf_cuerpo['LLAVE'].str.strip()
        ddf_cuerpo = ddf_cuerpo.sort_values(by='LLAVE')

        for col in ddf_2.columns:
            ddf_2[col] = ddf_2[col].str.strip()
            ddf_2[col] = ddf_2[col].fillna('')
        
        ddf_2['LLAVE'] = ddf_2['INT'] + ddf_2['PRODUCTO'] + ddf_2['SUBPRODUCTO'] + ddf_2['GARANTIA'] + ddf_2['TIPO_PLAZO'] + ddf_2['PLAZO'] + ddf_2['SECTOR'] + ddf_2['SUBSECTOR'] + ddf_2['CNAE'] + ddf_2['ETUTELADA'] + ddf_2['AMBITO'] + ddf_2['MOROSIDAD'] + ddf_2['INVERSION'] + ddf_2['COD_OPER'] + ddf_2['CONCEPTO'] + ddf_2['SUBCONCEPTO'] + ddf_2['DIVISA'] + ddf_2['CTA2']
        columnas_fin_2 = ['CUENTA','LLAVE']
        ddf_2_slim = ddf_2[columnas_fin_2]
        ddf_2_slim['LLAVE'] = ddf_2_slim['LLAVE'].str.replace('\xa0', '').str.replace('\x00', '').str.strip()

        ddf_rech = dd.merge(ddf_cuerpo,ddf_2_slim,on='LLAVE',how='left')
        for col in ddf_rech.columns:
            ddf_rech[col] = ddf_rech[col].astype(str)
        columnas_fin_cuerpo = ['A','DESCRIPCION','INT','F.CONTAB','ORIGEN','DEST.','OPER.','CORR.','CUENTA','DEBE','HABER','DEBE - DIV','HABER - DIV','PROD','SUBPROD','GAR','TPLZ','PLZ','SUBS','BE','CNAE','EMP','AMB','MOR','INV','OP','COD','DIV','CTA2']
        ddf_rech_slim = ddf_rech[columnas_fin_cuerpo]

        ddf_rech = ddf_rech_slim
        ddf_rech['-'] = ''

        logger.info("Transformación de datos de rechazos completada.")
        return ddf_rech
    except Exception:
        logger.exception("Error durante la transformación de datos de rechazos.")
        raise

def run(config, fecha_contable):
    """
    Orquesta el proceso ETL completo para el paquete S-C-R.
    """
    print("===== EJECUTANDO PAQUETE: S-C-R =====")
    logger.info("===== EJECUTANDO PAQUETE: S-C-R =====")
    conf_pc = config['scr']
    dask.config.set(scheduler='threads')
    
    # 1. Obtener el nombre del archivo de origen
    nombre_archivo_s = conf_pc['suspensos']['archivo_origen_txt'].format(aa=fecha_contable.strftime('%y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    nombre_archivo_ms = conf_pc['mov_suspenso']['archivo_origen_txt'].format(aa=fecha_contable.strftime('%y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    nombre_archivo_c = conf_pc['compensaciones']['archivo_origen_txt'].format(aa=fecha_contable.strftime('%y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    nombre_archivo_r = conf_pc['rechazos']['archivo_origen_txt'].format(aa=fecha_contable.strftime('%y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    nombre_archivo_rt = conf_pc['ristra']['archivo_origen_txt'].format(mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
    ruta_origen_s = os.path.join(config['rutas']['origen'], nombre_archivo_s)
    ruta_origen_ms = os.path.join(config['rutas']['origen'], nombre_archivo_ms)
    ruta_origen_c = os.path.join(config['rutas']['origen'], nombre_archivo_c)
    ruta_origen_r = os.path.join(config['rutas']['origen'], nombre_archivo_r)
    ruta_origen_rt = os.path.join(config['rutas']['origen'], nombre_archivo_rt)


    # 2. Verificar si el archivo de origen existe y tiene datos
    if  utils.archivo_tiene_datos(ruta_origen_s) and utils.archivo_tiene_datos(ruta_origen_ms):
        # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        logger.info("Preparando entorno de reporte para S-C-R.")
        archivo_destino = conf_pc['archivo_destino'].format(aaaa=fecha_contable.strftime('%Y'),mm=fecha_contable.strftime('%m'),dd=fecha_contable.strftime('%d'))
        ruta_destino_excel = utils.preparar_entorno_reporte(logger, config, 'scr', fecha_contable, '', archivo_destino, False)
        
        # 4. Leer los datos del archivo de texto de ancho fijo
        logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_s}")
        colspecs = [(spec[0], spec[1]) for spec in conf_pc['suspensos']['colspecs']]
        colnames = [spec[2] for spec in conf_pc['suspensos']['colspecs']]
        db_crudo = db.read_text(ruta_origen_s, encoding='cp1252')
        ddf_lineas = db_crudo.to_dataframe(columns=['linea'])
        columnas_lista = []
        for (inicio, fin), nombre in zip(colspecs, colnames):
            serie_columna = ddf_lineas['linea'].str.slice(inicio, fin)
            serie_columna.name = nombre
            columnas_lista.append(serie_columna)
        ddf_crudo_1 = dd.concat(columnas_lista, axis=1)
        ddf_crudo_1 = ddf_crudo_1.astype(str)

        logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_ms}")
        colspecs = [(spec[0], spec[1]) for spec in conf_pc['mov_suspenso']['colspecs']]
        colnames = [spec[2] for spec in conf_pc['mov_suspenso']['colspecs']]
        ddf_crudo_2 = dd.read_fwf(
            ruta_origen_ms,
            encoding='cp1252',
            colspecs=colspecs, 
            names=colnames, 
            dtype=str, 
            header=None,
            # npartitions=4 
        )
        
        # 5. Aplicar las transformaciones de negocio
        ddfm_transformado, ddfs_transformado = transformar_datos_s(ddf_crudo_1, ddf_crudo_2, ruta_destino_excel)

        # # 6. Seleccionar y reordenar las columnas finales
        ddf_final_1  = ddfm_transformado[conf_pc['mov_suspenso']['columnas_a_pegar']]
        ddf_final_2  = ddfs_transformado[conf_pc['suspensos']['columnas_a_pegar']]

        # # 7. Computar el resultado y convertirlo a un DataFrame de Pandas.
        df_final_1 = ddf_final_1.compute()
        df_final_2 = ddf_final_2.compute() 

        # # 8. Generar el reporte final en Excel
        logger.info("Generando reporte final en Excel para Suspensos y Mov Suspensos.")
        excel_handler.generar_reporte_excel(
            df_final_1,
            ruta_destino_excel,
            config,
            'scr',
            fecha_contable,
            'A2',
            False,
            'MOVSUSPENSO'
        )
        excel_handler.generar_reporte_excel(
            df_final_2,
            ruta_destino_excel,
            config,
            'scr',
            fecha_contable,
            'A10',
            False,
            'Suspenso'
        )
    else:
        logger.warning(f"Los archivos '{nombre_archivo_s}' y '{nombre_archivo_ms}' están vacíos o no existen. Saltando proceso.")

    if utils.archivo_tiene_datos(ruta_origen_c):
        # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        archivo_destino = conf_pc['archivo_destino']
        
        # 4. Leer los datos del archivo de texto de ancho fijo
        logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_c}")
        colspecs = [(spec[0], spec[1]) for spec in conf_pc['compensaciones']['colspecs']]
        colnames = [spec[2] for spec in conf_pc['compensaciones']['colspecs']]
        db_crudo = db.read_text(ruta_origen_c, encoding='cp1252')
        ddf_lineas = db_crudo.to_dataframe(columns=['linea'])
        columnas_lista = []
        for (inicio, fin), nombre in zip(colspecs, colnames):
            serie_columna = ddf_lineas['linea'].str.slice(inicio, fin)
            serie_columna.name = nombre
            columnas_lista.append(serie_columna)
        ddf_crudo_c = dd.concat(columnas_lista, axis=1)
        ddf_crudo_c = ddf_crudo_c.astype(str)
        
        # 5. Aplicar las transformaciones de negocio
        ddfc_transformado = transformar_datos_c(ddf_crudo_c, ruta_destino_excel)

        # 6. Seleccionar y reordenar las columnas finales
        ddf_final_c  = ddfc_transformado[conf_pc['compensaciones']['columnas_a_pegar']]
        # 7. Computar el resultado y convertirlo a un DataFrame de Pandas.
        df_final_c = ddf_final_c.compute()

        # 8. Generar el reporte final en Excel
        logger.info("Generando reporte final en Excel para Compensaciones.")
        excel_handler.generar_reporte_excel(
            df_final_c,
            ruta_destino_excel,
            config,
            'scr',
            fecha_contable,
            'A10',
            False,
            'Compensación'
        )
    else:
        logger.warning(f"El archivo '{nombre_archivo_c}' está vacío o no existe. Saltando proceso.")

    if utils.archivo_tiene_datos(ruta_origen_r) and utils.archivo_tiene_datos(ruta_origen_rt):
        # 3. Preparar entorno: Copiar origen a respaldo y plantilla a destino
        archivo_destino = conf_pc['archivo_destino']
        
        # 4. Leer los datos del archivo de texto de ancho fijo
        logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_r}")
        colspecs = [(spec[0], spec[1]) for spec in conf_pc['rechazos']['colspecs']]
        colnames = [spec[2] for spec in conf_pc['rechazos']['colspecs']]
        db_crudo = db.read_text(ruta_origen_r, encoding='cp1252')
        ddf_lineas = db_crudo.to_dataframe(columns=['linea'])
        columnas_lista = []
        for (inicio, fin), nombre in zip(colspecs, colnames):
            serie_columna = ddf_lineas['linea'].str.slice(inicio, fin)
            serie_columna.name = nombre
            columnas_lista.append(serie_columna)
        ddf_crudo_1 = dd.concat(columnas_lista, axis=1)
        ddf_crudo_1 = ddf_crudo_1.astype(str)

        logger.info(f"Leyendo datos del archivo de origen: {ruta_origen_rt}")
        colspecs = [(spec[0], spec[1]) for spec in conf_pc['ristra']['colspecs']]
        colnames = [spec[2] for spec in conf_pc['ristra']['colspecs']]
        ddf_crudo_2 = dd.read_fwf(
            ruta_origen_rt,
            encoding='latin-1',
            colspecs=colspecs, 
            names=colnames, 
            dtype=str, 
            header=None,
            # npartitions=4 
        )
        
        # 5. Aplicar las transformaciones de negocio
        ddfr_transformado = transformar_datos_r(ddf_crudo_1, ddf_crudo_2, ruta_destino_excel)

        # 6. Seleccionar y reordenar las columnas finales
        ddf_final_1  = ddfr_transformado[conf_pc['rechazos']['columnas_a_pegar']]

        # 7. Computar el resultado y convertirlo a un DataFrame de Pandas.
        df_final_1 = ddf_final_1.compute()

        # 8. Generar el reporte final en Excel
        logger.info("Generando reporte final en Excel para Rechazos.")
        excel_handler.generar_reporte_excel(
            df_final_1,
            ruta_destino_excel,
            config,
            'scr',
            fecha_contable,
            'A10',
            True,
            'Rechazos'
        )
    else:
        logger.warning(f"Los archivos '{nombre_archivo_r}' y '{nombre_archivo_rt}' están vacíos o no existen. Saltando proceso.")
        return

    # 9. Subir el archivo generado a Google Drive mediante Google Apps Script
    id, form = utils.obtener_id_formato('SCR')
    upload_drive.main(logger, 'p044069', ruta_destino_excel, id, form)
    print("===== PAQUETE: S-C-R FINALIZADO =====")
    logger.info("===== PAQUETE: S-C-R FINALIZADO =====")