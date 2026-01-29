import os
import time
import importlib
import inspect
from .. import utils
from datetime import datetime
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
from rich.columns import Columns
from rich.prompt import Prompt
from InquirerPy import inquirer
from selenium.webdriver.common.by import By
from selenium.webdriver.edge.service import Service
from selenium.webdriver.edge.options import Options
from selenium import webdriver

console = Console()

def init(user):
    profile_directory = "Default"
    options = Options()
    options.use_chromium = True
    options.add_argument(f"--user-data-dir=C:/Users/{user}/AppData/Local/Microsoft/Edge/User Data")
    options.add_argument(f"--profile-directory={profile_directory}")
    options.add_argument("--start-maximized")
    service = Service(executable_path="./libs/msedgedriver.exe")  # Ensure geckodriver is in this location or PATH

    driver = webdriver.Edge(service=service, options=options)
    return driver

def ejecutar_paquete(nombre_modulo, config, fecha_contable):
    """
    Importa dinámicamente el módulo y ejecuta su función run.
    """
    try:
        # 1. Construir la ruta del módulo (ej: src.packages.centros_etl)
        ruta_full = f"src.packages.{nombre_modulo}"
        
        # 2. Importar o recargar el módulo
        modulo = importlib.import_module(ruta_full)
        importlib.reload(modulo) # Asegura que usemos la versión más reciente del archivo
        
        # 3. Verificar si existe la función run
        if hasattr(modulo, 'run'):
            # Ejecutamos la función y esperamos a que termine
            func_run = getattr(modulo, 'run')
            
            # --- DETERMINAR PARÁMETROS ---
            sig = inspect.signature(func_run)
            parametros = sig.parameters # Devuelve un diccionario de parámetros
            
            # Caso 1: Validar si requiere exactamente (config, fecha_contable)
            nombres_params = list(parametros.keys())
            
            # Lógica de ejecución basada en lo que pida la función
            if 'config' in parametros and 'fecha_contable' in parametros:
                func_run(config, fecha_contable)
            elif 'config' in parametros:
                func_run(config)
            elif len(parametros) == 0:
                func_run()
            else:
                return f"Error: Firma de run() incompatible: {nombres_params}"
            return True
        else:
            return "Error: No existe función run()"
            
    except Exception as e:
        return f"Error: {str(e)}"

def obtener_paquetes_locales():
    """Lee la carpeta src/packages y devuelve una lista de nombres de archivos .py"""
    ruta_packages = os.path.join("src", "packages")
    if not os.path.exists(ruta_packages):
        return []
    
    # Listar archivos, filtrar solo .py y excluir __init__.py
    archivos = [f[:-3] for f in os.listdir(ruta_packages) 
                if f.endswith(".py") and f != "__init__.py"]
    return sorted(archivos)

def logear_edge(user,contraseña):
    web_carga = "https://mail.bbva.com/"
    driver = ""
    
    try: 
        driver = init(user)
    except Exception as e:
        driver = init(user)
    
    driver.get(web_carga)
    time.sleep(15)

    if len(driver.find_elements(By.XPATH, "//*[@id='username']")) > 0:
        driver.find_element(By.XPATH, "//*[@id='username']").send_keys(user)
        time.sleep(1)
        driver.find_element(By.XPATH, "//*[@id='password']").send_keys(contraseña)

        boton_login = driver.find_element(By.XPATH, "//*[@id='btn_2']")
        driver.execute_script('arguments[0].click();', boton_login)
        time.sleep(30)
        return True
    else:
        return True

def validar_acceso():
    """Pantalla de logueo con validación de estructura"""
    console.clear()
    console.print(Panel.fit("[bold blue]ETL REPORTERIA - SEGUIMIENTO CONTABLE[/bold blue]", border_style="blue"))
    
    while True:
        user = Prompt.ask("[white]Usuario[/white]")
        password = Prompt.ask("[white]Contraseña[/white]", password=True)
        
        # Validación de longitud y estructura básica (ej: no vacío y largo suficiente)
        if len(user) >= 7 and len(password) >= 8:
            console.print("[bold green]✔ Estructura de credenciales válida.[/bold green]")
            time.sleep(1)
            return user, password
        else:
            console.print("[bold red]✘ Error:[/bold red] Usuario (mín. 7 chars) o Password (mín. 8 chars) incorrectos.")

def generar_dashboard(reportes_status, fecha_contable):
    """Genera la visualización del encabezado y la tabla de estados"""
    # Encabezado: Equipo a la izquierda, Fecha a la derecha
    header = Table.grid(expand=True)
    header.add_column(justify="left")
    header.add_column(justify="right")
    header.add_row(f"[bold cyan]💻 SEGUIMIENTO CONTABLE[/bold cyan]", 
                   f"[bold yellow]📅 FECHA: {fecha_contable}[/bold yellow]")
    
    # Tabla de Reportes
    table = Table(show_header=True, header_style="bold magenta", expand=True)
    table.add_column("ID", width=4, justify="center")
    table.add_column("Nombre del Paquete", style="white")
    table.add_column("Estado de Ejecución", justify="center")

    for i, r in enumerate(reportes_status):
        status = r['status']
        # Formateo de colores por estado
        color = "cyan"
        if status == "Cargado": color = "bold green"
        elif status == "En proceso": color = "bold yellow"
        elif status == "Subiendo": color = "bold blue"
        elif status == "Error": color = "bold red"
        
        table.add_row(str(i+1), r['nombre'], f"[{color}]{status}[/{color}]")
    
    return Panel(Columns([header, "\n", table]), title="[bold white]Listado de Reportes[/bold white]", border_style="white")

def terminal_main(fecha_contable):
    # 1. Login
    usuario, contraseña = validar_acceso()
    login = logear_edge(usuario, contraseña)
    
    if login:
        # 2. Escaneo de archivos en src/packages
        paquetes_disponibles = obtener_paquetes_locales()
        
        if not paquetes_disponibles:
            console.print("[bold red]No se encontraron paquetes en src/packages.[/bold red]")
            return

        # 3. Selección de reportes a ejecutar
        console.clear()
        seleccionados = inquirer.checkbox(
            message="Seleccione los reportes a ejecutar (Espacio para marcar, Enter para confirmar):",
            choices=paquetes_disponibles,
            pointer="👉",
            enabled_symbol="✅ ",
            disabled_symbol="⬜ "
        ).execute()

        if not seleccionados:
            console.print("[yellow]Cancelado por el usuario.[/yellow]")
            return

        # 4. Inicializar estados
        status_list = [{"nombre": n, "status": "Pendiente"} for n in seleccionados]
        config = utils.cargar_configuracion()

        # 5. Dashboard en Vivo
        console.clear()
        with Live(generar_dashboard(status_list, fecha_contable), refresh_per_second=4) as live:
            for reporte in status_list:
                # FLUJO DINÁMICO DE ESTADOS
                reporte['status'] = "En proceso"
                live.update(generar_dashboard(status_list, fecha_contable))
                
                # EJECUCIÓN REAL
                resultado = ejecutar_paquete(reporte['nombre'], config, fecha_contable)
                
                if resultado is True:
                    reporte['status'] = "Cargado"
                else:
                    reporte['status'] = "Error"
                    # Opcional: registrar el error específico en el log
                
                live.update(generar_dashboard(status_list, fecha_contable))

        console.print("\n[bold green]✔ ¡Ejecución terminada para todos los reportes![/bold green]")

# --- Bloque de ejecución ---
if __name__ == "__main__":
    fecha_contable = utils.calcular_fecha_contable()
    terminal_main(fecha_contable)