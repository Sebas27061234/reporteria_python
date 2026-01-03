import pandas as pd
import xlwings as xw
import os
import shutil

def pegar_cabeceras_excel(dataframe: pd.DataFrame, ruta_destino_excel: str, hoja: str):
    """
    Abre el archivo de Excel destino y pega las columnas cabecera.
    """
    cabeceras = dataframe[['descripcion']]
    celda_inicio = 'A1'

    with xw.App(visible=False) as app:
        wb_destino = app.books.open(ruta_destino_excel)
        hoja_destino = wb_destino.sheets[hoja]
        hoja_destino.activate()
        hoja_destino.range(celda_inicio).options(pd.DataFrame, header=False, index=False).value = cabeceras
        wb_destino.save()
        wb_destino.close()

def generar_reporte_excel(dataframe: pd.DataFrame, ruta_destino_excel: str, config: dict, tipo_reporte: str, fecha_contable, celda_inicio: str = 'A2', macro: bool = True, hoja: str = ''):
    """
    Escribe el dataframe en Excel y ejecuta una macro externa con parámetros.
    """
    conf_reporte = config[tipo_reporte]
    # Obtiene la celda de inicio del config, si no existe, usa 'A2' por defecto
    celda_inicio = conf_reporte.get('celda_inicio', celda_inicio)

    # 'with' asegura que la instancia de Excel se cierre correctamente
    with xw.App(visible=False) as app:
        # 1. Abrir el libro de destino donde se pegarán los datos
        wb_destino = app.books.open(ruta_destino_excel)
        if hoja != '':
            hoja_destino = wb_destino.sheets[hoja]
        else:
            hoja_destino = wb_destino.sheets[0]
        
        rango_completo = hoja_destino.range(celda_inicio).resize(dataframe.shape[0], dataframe.shape[1])
        rango_completo.number_format = '@'
        print(f"Celdas de destino pre-formateadas como 'Texto' para conservar el formato original.")
        # 2. Escribir el DataFrame en la celda de inicio especificada
        hoja_destino.range(celda_inicio).options(pd.DataFrame, index=False, header=False).value = dataframe
        print(f"Datos escritos en '{os.path.basename(ruta_destino_excel)}' comenzando en la celda {celda_inicio}.")
        
        wb_destino.save()
        if macro:
            # 3. Ejecutar la Macro Externa (si está definida en la config)
            if 'archivo_macro' in conf_reporte and conf_reporte['archivo_macro']:
                ruta_macros = os.path.join(config['rutas']['macros'], conf_reporte['archivo_macro'])
                nombre_macro = conf_reporte['nombre_macro']
                wb_macros = app.books.open(ruta_macros)
                macro_a_ejecutar = wb_macros.macro(nombre_macro)

                valores_disponibles = {
                    'fecha': fecha_contable.strftime('%d/%m/%Y'),
                    'ruta': ruta_destino_excel,
                    'ruta_s': f'O:\\Control Contable\Saldos Contables\{fecha_contable.strftime('%Y')}\{fecha_contable.strftime('%m')}\SALDIAMN X_OFC {fecha_contable.strftime('%d%m%Y')}.xlsx'
                }
                
                nombres_params_requeridos = conf_reporte.get('macro_parametros', [])
                args_para_macro = [valores_disponibles[nombre] for nombre in nombres_params_requeridos]
                
                # Ejecutar la macro pasándole la fecha y la ruta como parámetros
                print(f"Ejecutando macro '{nombre_macro}' con {len(args_para_macro)} parámetro(s)...")
                macro_a_ejecutar(*args_para_macro)
                
                print("Macro ejecutada con éxito.")
                wb_macros.close()

        # Guardar y cerrar el libro de destino
        #wb_destino.save()
        #wb_destino.close()

    # 4. Copiar a la Ruta Final (si aplica)
    if 'ruta_destino_secundario' in conf_reporte:
        ruta_final = os.path.join(conf_reporte['ruta_destino_secundario'], conf_reporte['archivo_destino_secundario'])
        os.makedirs(conf_reporte['ruta_destino_secundario'], exist_ok=True)
        shutil.copy(ruta_destino_excel, ruta_final)
        print(f"Reporte final copiado a: {ruta_final}")