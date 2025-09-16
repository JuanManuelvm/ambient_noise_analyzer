# ambient_noise_analyzer.py
#
# Una aplicación Python para el análisis en tiempo real y a largo plazo
# del ruido sísmico ambiental utilizando ObsPy.
#
# Este script se conecta a un servidor SeedLink, adquiere datos de forma de onda
# de forma continua, obtiene los metadatos del instrumento desde un servidor FDSN,
# calcula las Densidades Espectrales de Potencia Probabilísticas (PPSD),
# y guarda periódicamente el estado y los gráficos resultantes.

import os
import time
import threading
from obspy import UTCDateTime, read_inventory
from obspy.clients.seedlink.easyseedlink import EasySeedLinkClient
from obspy.clients.fdsn import Client as FDSNClient
from obspy.signal import PPSD
from obspy.core.inventory import Inventory
from obspy.core.stream import Stream

class RealTimePPSDClient(EasySeedLinkClient):
    """
    Una clase cliente SeedLink personalizada que hereda de EasySeedLinkClient
    para realizar análisis PPSD en tiempo real.
    Gestiona la obtención de metadatos, la creación y actualización de objetos PPSD,
    y el almacenamiento en caché de la información para un funcionamiento eficiente.
    """
    def __init__(self, seedlink_url, fdsn_client_url, output_dir):
        """
        Inicializa el cliente.
        :param fdsn_client_url: URL o nombre del cliente FDSN para obtener metadatos (ej. "IRIS", "GEOFON").
        :param output_dir: Directorio donde se guardarán los archivos .npz y .png.
        """
        #Prueba Juan Manuel, cambios por bug en EasySeedLinkClient
        super().__init__(server_url=seedlink_url, autoconnect=False)
        # No se pasa la URL del servidor aquí, se hará en el método connect.
        #super().__init__(None)
        print("Inicializando cliente FDSN...")
        self.fdsn_client = FDSNClient(fdsn_client_url)
        self.output_dir = output_dir
        self.ppsds = {}  # Diccionario para almacenar objetos PPSD: {trace_id: ppsd_object}
        self.inventories = {}  # Diccionario para almacenar inventarios: {trace_id: inventory_object}
        self.lock = threading.Lock()  # Para operaciones seguras entre hilos
        # Crear directorio de salida si no existe
        if not os.path.exists(self.output_dir):
            os.makedirs(self.output_dir)
            print(f"Directorio de salida creado: {self.output_dir}")
        # Cargar PPSDs existentes al iniciar
        self.load_existing_ppsds()

    def load_existing_ppsds(self):
        """
        Busca y carga archivos .npz y .xml existentes desde el directorio de salida
        para reanudar el análisis.
        """
        print("Buscando análisis PPSD previos para reanudar...")
        with self.lock:
            for filename in os.listdir(self.output_dir):
                if filename.endswith(".npz"):
                    ppsd_id = filename[:-4]
                    npz_path = os.path.join(self.output_dir, filename)
                    inv_path = os.path.join(self.output_dir, f"{ppsd_id}.xml")
                    if not os.path.exists(inv_path):
                        print(f"Se encontró {npz_path} pero falta el archivo de inventario {inv_path}. No se puede cargar.")
                        continue
                    try:
                        print(f"Cargando inventario desde {inv_path}...")
                        inventory = read_inventory(inv_path)
                        self.inventories[ppsd_id] = inventory
                        print(f"Cargando PPSD desde {npz_path}...")
                        # Se necesita proporcionar los metadatos al cargar
                        ppsd = PPSD.load_npz(npz_path, metadata=inventory)
                        self.ppsds[ppsd_id] = ppsd
                        print(f"Análisis para {ppsd_id} reanudado exitosamente.")
                    except Exception as e:
                        print(f"Error al cargar PPSD/Inventario para {ppsd_id}: {e}")
        print("Búsqueda de análisis previos finalizada.")

    def fetch_inventory(self, trace):
        """
        Obtiene el inventario para un trazo dado desde el servidor FDSN.
        :param trace: El objeto Trace para el cual obtener metadatos.
        :return: Un objeto Inventory, o None si falla.
        """
        try:
            inventory = self.fdsn_client.get_stations(
                network=trace.stats.network,
                station=trace.stats.station,
                location=trace.stats.location,
                channel=trace.stats.channel,
                starttime=trace.stats.starttime,
                endtime=trace.stats.endtime,
                level="response"
            )
            print(f"Inventario descargado exitosamente para {trace.id}")
            return inventory
        except Exception as e:
            print(f"Fallo al descargar el inventario para {trace.id}: {e}")
            return None

    def on_data(self, trace):
        """
        Callback que se ejecuta cada vez que se recibe un trazo de datos completo.
        :param trace: Objeto Trace recibido del servidor.
        """
        trace_id = trace.id
        print(f"Datos recibidos para: {trace_id}")
        with self.lock:
            # Si es la primera vez que vemos este canal, necesitamos inicializar su PPSD
            if trace_id not in self.ppsds:
                print(f"Nuevo canal detectado: {trace_id}. Obteniendo metadatos...")
                inventory = self.fetch_inventory(trace)
                if inventory:
                    self.inventories[trace_id] = inventory
                    # Guardar inventario en disco
                    inv_path = os.path.join(self.output_dir, f"{trace_id}.xml")
                    inventory.write(inv_path, format="STATIONXML")

                    # Crear PPSD con una ventana razonable (ej. 600s = 10 min)
                    self.ppsds[trace_id] = PPSD(
                        trace.stats,
                        metadata=inventory,
                        ppsd_length=10.0,  # puedes ajustar
                        overlap=0.5,
                        db_bins=(-200, -50, 1.0),
                        skip_on_gaps=True
                    )
                    print(f"Objeto PPSD creado para {trace_id}")

                    # Inicializar buffer para este canal
                    if not hasattr(self, "buffers"):
                        self.buffers = {}
                    self.buffers[trace_id] = Stream()
                else:
                    print(f"No se pudieron obtener metadatos para {trace_id}. Se ignorará el trazo.")
                    return

            # ---- Acumulación en buffer ----
            self.buffers[trace_id] += trace
            self.buffers[trace_id].merge(method=1, fill_value="interpolate")

            # Verificar duración acumulada
            dur = self.buffers[trace_id][0].stats.endtime - self.buffers[trace_id][0].stats.starttime
            if dur >= self.ppsds[trace_id].ppsd_length:
                try:
                    print(f"✅ Enviando bloque al PPSD ({trace_id}, duración={dur} s)")
                    self.ppsds[trace_id].add(self.buffers[trace_id])
                    # Reiniciar buffer
                    self.buffers[trace_id].clear()
                except Exception as e:
                    if "part of the PPSD" in str(e):
                        pass  # esperado si se reinicia conexión
                    else:
                        print(f"Error al añadir datos al PPSD para {trace_id}: {e}")


def save_and_plot_thread_func(client, interval_seconds):
    while True:
        time.sleep(interval_seconds)
        print(f"\nHILO DE GUARDADO: Iniciando proceso de guardado y ploteo...\n")
        with client.lock:
            if not client.ppsds:
                print("HILO DE GUARDADO: No hay objetos PPSD para procesar todavía.")
                continue
            for ppsd_id, ppsd in client.ppsds.items():
                num_blocks = len(ppsd.times_processed)
                print(f"HILO DE GUARDADO: {ppsd_id} tiene {num_blocks} bloques procesados.")
                if num_blocks == 0:
                    print(f"HILO DE GUARDADO: {ppsd_id} aún no tiene bloques listos. Saltando guardado.")
                    continue
                try:
                    npz_file = os.path.join(client.output_dir, f"{ppsd_id}.npz")
                    img_file = os.path.join(client.output_dir, f"{ppsd_id}.png")

                    ppsd.save_npz(npz_file)
                    ppsd.plot(filename=img_file, show=False)

                    print(f"HILO DE GUARDADO: {ppsd_id} guardado en {npz_file} y ploteado en {img_file}")
                except Exception as e:
                    print(f"HILO DE GUARDADO: Error al guardar/plotear PPSD para {ppsd_id}: {e}")
        print(f"\nHILO DE GUARDADO: Proceso finalizado. Esperando {interval_seconds} segundos.\n")


if __name__ == '__main__':
    # --- Configuración de la Aplicación ---
    SEEDLINK_SERVER = '45.5.164.194'
    SEEDLINK_PORT = 18000
    FDSN_URL = "UNIVALLE"  # Cliente FDSN (ej. 'IRIS', 'GEOFON', 'ORFEUS')
    # Lista de estaciones a monitorear. Formato: (network, station, channel)
    
    OUTPUT_DIR = "ppsd_output"
    SAVE_INTERVAL_MINUTES = 0.1
    seedlink_url = "geofon.gfz-potsdam.de:18000"
    # ------------------------------------
    # Inicializar el cliente personalizado
    client = RealTimePPSDClient(seedlink_url,fdsn_client_url=FDSN_URL, output_dir=OUTPUT_DIR)
    # Generar lista dinámica de estaciones para la red "GE" y canal "HHZ"
    network_code = "GE"
    channel_code = "HHZ"
    try:
        inventory = client.fdsn_client.get_stations(level="station")
        STATIONS_TO_MONITOR = []
        for net in inventory:
            for sta in net.stations:
                for cha in sta.channels:
                    STATIONS_TO_MONITOR.append((net.code, sta.code, cha.code))
        print(f"Estaciones y canales encontrados: {len(STATIONS_TO_MONITOR)}")
    except Exception as e:
        print(f"Error al obtener estaciones: {e}")
        STATIONS_TO_MONITOR = []
    # Iniciar el hilo de guardado y ploteo en segundo plano
    save_interval_seconds = SAVE_INTERVAL_MINUTES * 60
    saver_thread = threading.Thread(
        target=save_and_plot_thread_func,
        args=(client, save_interval_seconds),
        daemon=True  # El hilo terminará cuando el programa principal lo haga
    )
    saver_thread.start()
    print("Hilo de guardado y ploteo iniciado en segundo plano.")

    # Seleccionar los flujos de datos a recibir
    for net, sta, cha in STATIONS_TO_MONITOR:
        print(f"Seleccionando flujo: {net}.{sta}..{cha}")
        client.select_stream(net, sta, cha)
    # Iniciar el bucle de recepción de datos (esta llamada es bloqueante)
    print("Iniciando bucle de recepción de datos. Presione Ctrl+C para detener.")
    try:
        client.connect()
        print("Iniciando bucle de recepción de datos. Presione Ctrl+C para detener.")
        client.run()
    except KeyboardInterrupt:
        print("\nDeteniendo el cliente...")
        client.close()
        print("Cliente detenido. El programa finalizará.")