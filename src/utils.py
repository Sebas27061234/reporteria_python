import yaml
import os
import shutil
import logging
import logging.config
import logging.handlers
import queue
from datetime import datetime, timedelta
import pyodbc

def setup_logging():
    if not os.path.exists('logs'):
        os.makedirs('logs')
    
    with open('config/logging.yml', 'rt') as f:
        config = yaml.safe_load(f.read())
    logging.config.dictConfig(config)

    # 2. Obtener el logger principal
    root_logger = logging.getLogger("etl_logger")

    # 3. CREAR LA COLA ASÍNCRONA
    # Esto hace que el ETL no se detenga a esperar que el disco escriba
    log_queue = queue.Queue(-1)  # Cola infinita
    queue_handler = logging.handlers.QueueHandler(log_queue)
    
    # El QueueListener escuchará la cola y usará los handlers del YAML para escribir
    listener = logging.handlers.QueueListener(log_queue, *root_logger.handlers)
    listener.start()

    return root_logger

def cargar_configuracion():
    with open('config/config.yml', 'r', encoding='utf-8') as file:
        return yaml.safe_load(file)

def cargar_feriados():
    try:
        with open('config/feriados.yml', 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f)
            # Extraer lista de fechas y convertirlas a objetos date
            return [datetime.strptime(str(f), "%Y-%m-%d").date() for f in data.get('feriados', [])]
    except (FileNotFoundError, yaml.YAMLError):
        return []

def calcular_fecha_contable():
    """
    Calcula la fecha contable según las reglas de negocio.
    - Mar a Sáb: día anterior.
    - Dom: viernes anterior (-2 días).
    - Lun: viernes anterior (-3 días).
    """
    print("Calculando fecha contable...")
    hoy = datetime.now()
    dia_semana = hoy.weekday() # Lunes es 0 y Domingo es 6
    feriados = cargar_feriados() # Lista de fechas de feriados

    if dia_semana == 0: # Lunes
        fecha_evaluar = hoy - timedelta(days=3)
    elif dia_semana == 6: # Domingo
        fecha_evaluar = hoy - timedelta(days=2)
    else: # Martes a Sábado
        fecha_evaluar = hoy - timedelta(days=1)
    
    fecha_contable = fecha_evaluar.date()

    """
    2. Validación de seguridad: 
    Si la fecha resultante es feriado o fin de semana, 
    seguimos restando de 1 en 1 hasta encontrar un día hábil real.
    """
    while fecha_contable in feriados or fecha_contable.weekday() >= 5:
        fecha_contable -= timedelta(days=1)

    return fecha_contable

def archivo_tiene_datos(ruta_archivo):
    """Verifica si un archivo existe y no está vacío."""
    return os.path.exists(ruta_archivo) and os.path.getsize(ruta_archivo) > 0

def preparar_entorno_reporte(config, tipo_reporte, fecha, nombre_archivo_origen, nombre_archivo_destino, respaldo = False):
    """
    Realiza las operaciones de archivos previas a la transformación.
    1. Copia el archivo TXT de origen a una carpeta de respaldo.
    2. Copia la plantilla de Excel a la carpeta de destino final.
    
    Retorna:
        str: La ruta completa al nuevo archivo de Excel en la carpeta de destino.
    """
    conf_reporte = config[tipo_reporte]
    
    # --- Construcción de Rutas ---
    origen_txt = os.path.join(config['rutas']['origen'], nombre_archivo_origen)
    plantilla_origen = os.path.join(config['rutas']['plantillas'], conf_reporte['plantilla_excel'])
    # Usa la ruta de destino específica del reporte
    ruta_destino = conf_reporte['ruta_destino'].format(aaaa=fecha.strftime('%Y'),mm=fecha.strftime('%m'))
    destino_excel = os.path.join(ruta_destino, nombre_archivo_destino)
    
    # --- Ejecución de Operaciones ---
    # 1. Asegurarse de que las carpetas de destino existan
    os.makedirs(ruta_destino, exist_ok=True)
    
    # 2. Copiar la plantilla a la carpeta de destino
    shutil.copy(plantilla_origen, destino_excel)
    print(f"Plantilla copiada a destino: {destino_excel}")

    # 3. Realizar el respaldo si se activa
    if respaldo:
        respaldo_txt = os.path.join(conf_reporte['ruta_respaldo'], f"{nombre_archivo_origen}")
        os.makedirs(conf_reporte['ruta_respaldo'], exist_ok=True)
        # 2. Copiar TXT a la carpeta de respaldo
        shutil.copy(origen_txt, respaldo_txt)
        print(f"Archivo de origen copiado a respaldo: {respaldo_txt}")

    
    return destino_excel

def enviar_correos(config, asunto, cuerpo_html, archivos_adjuntos=[], destinatarios=[], copia_destinatarios=[], copia_oculta_destinatarios=[]):
    """Función placeholder para el envío de correos electrónicos."""
    SERVER = config['mails']['server']
    DATABASE = config['mails']['base_datos']

    try:
        conn = pyodbc.connect(f"DRIVER={{SQL SERVER}};SERVER={SERVER};DATABASE={DATABASE};Trusted_Connection=yes")
        cursor = conn.cursor()

        sql_accion = "DECLARE @FECHA NVARCHAR(10) set @FECHA = CONVERT (DATE,GETDATE()) DECLARE @asunto nvarchar(max) set @asunto = ? + @FECHA DECLARE @htmltotal VARchar(MAX) set @htmltotal= ? EXEC msdb.dbo.sp_send_dbmail @profile_name='ControlContable', @recipients=?, @copy_recipients =?, @blind_copy_recipients = ?, @body = @htmltotal, @subject = @asunto, @body_format = 'HTML', @query_no_truncate = 1, @attach_query_result_as_file = 0, @file_attachments=?; SELECT 'Correo enviado exitosamente.' AS Resultado;"
        params = [
            asunto,
            cuerpo_html,
            ';'.join(destinatarios), # Para el segundo '?' (recipients)
            ';'.join(copia_destinatarios), # Para el tercer '?' (copy_recipients)
            ';'.join(copia_oculta_destinatarios), # Para el cuarto '?' (blind_copy_recipients)
            ';'.join(archivos_adjuntos)  # Para el quinto '?' (file_
        ]
        sql_reporte = "SELECT 'Correo enviado exitosamente.' AS Resultado;"
        print("Ejecutando consulta para enviar correo...")
        cursor.execute(sql_accion, params)

        # Paso 2: Ejecutar la consulta de reporte
        cursor.execute(sql_reporte)

        # Paso 3: Leer el resultado de la última consulta (la única que devuelve un result set)
        resultado = cursor.fetchone()
        if resultado:
            print(f"✅ Éxito: El servidor SQL reporta: {resultado[0]}")
        conn.commit()
    except pyodbc.Error as ex:
        sqlstate = ex.args[0]
        print(f"❌ Error al ejecutar la consulta SQL: {sqlstate}")
        print(ex)
    finally:
        if 'conn' in locals() and conn:
            conn.close()
            print("Conexion cerrada.")