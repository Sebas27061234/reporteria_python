from selenium.webdriver.common.by import By
from selenium.webdriver.edge.service import Service
from selenium.webdriver.edge.options import Options
from selenium import webdriver
import time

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

def main(logger,user,archivo,id_Carpeta,modo):
    web_carga = "https://script.google.com/a/macros/bbva.com/s/AKfycbwNUsFKoPM9YdMy-RlJppqzzyKGHLQU3MQFYUW9BaeqbpE6kysl5fiRqQuYjmg2_J0e/exec"
    driver = ""
    
    try: 
        driver = init(user)
    except Exception as e:
        logger.error("Oops!", e.__class__, "occurred.")
        driver = init(user)
    
    driver.get(web_carga)
    time.sleep(10)
   
    iframe = driver.find_elements(By.TAG_NAME,"iframe")[0]
    driver.switch_to.frame(iframe)

    iframe = driver.find_elements(By.TAG_NAME,"iframe")[0]
    driver.switch_to.frame(iframe)

    driver.find_element(By.XPATH, "//*[@id='myFile']").send_keys(archivo)
    time.sleep(1)
    driver.find_element(By.XPATH, "//*[@id='folderId']").send_keys(id_Carpeta)
    
    if modo == 'Convertir':
        boton_download = driver.find_element(By.XPATH, "//*[@id='submit_form_convert']")
    else:
        boton_download = driver.find_element(By.XPATH, "//*[@id='submit_form']")

    driver.execute_script('arguments[0].click();', boton_download)
    time.sleep(2)

    div_respuesta = driver.find_element(By.XPATH,"//*[@id='message']")

    while True:
        if "subido completamente." in div_respuesta.text:
            break
        elif "convertido a Google Sheets y subido correctamente a la carpeta." in div_respuesta.text:
            break
        elif "No se pudo subir el archivo" in div_respuesta.text:
            break
        elif "Error:" in div_respuesta.text:
            break
        time.sleep(5)
    
    logger.info(div_respuesta.text)
    driver.quit()