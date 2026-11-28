# Nodo del Campo de Datos (ADS)
#
# Uso:  python nodo.py conf/nodo1.json
#
# Lo que hace el nodo:
#  - acepta conexiones de otros nodos y de células
#  - se conecta a los nodos que vienen en "vecinos" del archivo de configuración
#  - todo mensaje CONTENT que llega se reenvía (broadcast) a todas las
#    conexiones menos a la que lo mandó
#  - para no ciclar guarda los msg_id que ya vio y además usa un TTL
#  - le va agregando su id a la "huella" del mensaje
#  - cada cierto tiempo manda un LATIDO para que todos sepan que sigue vivo
import datetime
import json
import os
import socket
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

# para que se vean bien los acentos en la consola de Windows
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

CARPETA = os.path.dirname(os.path.abspath(__file__))
MAX_VISTOS = 10000

config = {}
mi_id = ""
conexiones = {}      # "ip:puerto" -> {"socket", "lock", "id", "rol", "tipo"}
vistos = {}          # msg_id ya procesados (dict para conservar el orden)
nodos_conocidos = {} # id del nodo -> "ip:puerto" donde escucha
dialogando = set()   # nodos a los que ya les estamos marcando
candado = threading.Lock()
archivo_log = None


candado_log = threading.Lock()   # para que dos hilos no mezclen sus líneas en la consola


def registrar(texto):
    hora = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
    linea = f"[{hora}] {texto}"
    with candado_log:
        print(linea, flush=True)
        if archivo_log:
            with open(archivo_log, "a", encoding="utf-8") as f:
                f.write(linea + "\n")


def enviar(direccion, mensaje):
    """Manda un mensaje por una conexión. Regresa True si se pudo."""
    con = conexiones.get(direccion)
    if con is None:
        return False
    datos = (json.dumps(mensaje) + "\n").encode("utf-8")
    try:
        with con["lock"]:
            con["socket"].sendall(datos)
        return True
    except OSError:
        return False


def difundir(mensaje, excepto=None, solo_nodos=False):
    """Broadcast: manda el mensaje a todas las conexiones menos a 'excepto'."""
    enviados = 0
    for direccion, con in list(conexiones.items()):
        if direccion == excepto:
            continue
        if solo_nodos and con["rol"] != "node":
            continue
        if enviar(direccion, mensaje):
            enviados += 1
    return enviados


def ya_conectado_con(otro_id):
    for con in list(conexiones.values()):
        if con["rol"] == "node" and con["id"] == otro_id:
            return True
    return False


# ---------------------------------------------------------------
# Procesamiento de mensajes
# ---------------------------------------------------------------

def procesar_hello(m, direccion):
    con = conexiones[direccion]
    con["id"] = m["node_id"]
    con["rol"] = m.get("role", "cell")
    con["tipo"] = m.get("cell_type", "")
    if con["rol"] == "node":
        ip = direccion.rsplit(":", 1)[0]
        nodos_conocidos[m["node_id"]] = f"{ip}:{m.get('port')}"
        registrar(f"NODO CONECTADO: {m['node_id']} ({direccion})")
        # le contamos a los vecinos qué nodos conocemos para completar la malla
        difundir({"type": "PEERS", "node_id": mi_id, "nodos": nodos_conocidos}, solo_nodos=True)
    else:
        registrar(f"CÉLULA CONECTADA: {m['node_id']} tipo={con['tipo']} ({direccion})")


def procesar_peers(m):
    # Regla para no abrir dos enlaces entre el mismo par: solo marca el nodo
    # con id mayor hacia el de id menor.
    for otro_id, endpoint in m["nodos"].items():
        if otro_id == mi_id:
            continue
        nodos_conocidos[otro_id] = endpoint
        if mi_id > otro_id and not ya_conectado_con(otro_id) and endpoint not in dialogando:
            registrar(f"NODO DESCUBIERTO: {otro_id} en {endpoint}")
            ip, puerto = endpoint.rsplit(":", 1)
            conectar_a(ip, int(puerto))


def procesar_content(m, direccion):
    codigo = m["content_code"]
    msg_id = m["msg_id"]
    es_latido = codigo == "LATIDO"

    # prevención de ciclos: si ya lo vimos no se reenvía
    if msg_id in vistos:
        if not es_latido:
            registrar(f"DUPLICADO DESCARTADO: {codigo} id={msg_id[:8]}")
        return
    vistos[msg_id] = True
    if len(vistos) > MAX_VISTOS:
        del vistos[next(iter(vistos))]

    if m["ttl"] <= 0:
        registrar(f"TTL AGOTADO: {codigo} id={msg_id[:8]}")
        return

    m["ttl"] -= 1
    m["huella"].append(mi_id)
    cuantos = difundir(m, excepto=direccion)

    if not es_latido or config.get("mostrar_latidos"):
        folio = f" folio={m['folio']}" if m.get("folio") else ""
        registrar(f"BROADCAST {codigo} id={msg_id[:8]}{folio} origen={m['node_id']} "
                  f"huella={'>'.join(m['huella'])} ttl={m['ttl']} -> {cuantos} conexión(es)")


def revisar_formato(m):
    """Devuelve el motivo si el mensaje no sirve, o None si está bien."""
    if not isinstance(m, dict):
        return "no es un objeto JSON"
    if m.get("type") not in ("HELLO", "PEERS", "CONTENT"):
        return "type desconocido"
    if not isinstance(m.get("node_id"), str):
        return "falta node_id"
    if m["type"] == "CONTENT":
        if not isinstance(m.get("msg_id"), str) or not isinstance(m.get("content_code"), str):
            return "CONTENT sin msg_id o content_code"
        if not isinstance(m.get("ttl"), int) or not isinstance(m.get("huella"), list):
            return "CONTENT sin ttl o huella"
    if m["type"] == "PEERS" and not isinstance(m.get("nodos"), dict):
        return "PEERS sin lista de nodos"
    return None


def atender(sock, direccion):
    """Lee los mensajes (uno por línea) de una conexión hasta que se cierre."""
    conexiones[direccion] = {"socket": sock, "lock": threading.Lock(), "id": None, "rol": "unknown", "tipo": ""}
    enviar(direccion, {"type": "HELLO", "node_id": mi_id, "role": "node", "port": config["puerto"]})
    pendiente = b""
    try:
        while True:
            datos = sock.recv(4096)
            if not datos:
                break
            pendiente += datos
            while b"\n" in pendiente:
                linea, pendiente = pendiente.split(b"\n", 1)
                if not linea.strip():
                    continue
                try:
                    m = json.loads(linea.decode("utf-8"))
                except ValueError:
                    registrar(f"MENSAJE DESCARTADO: no es JSON ({direccion})")
                    continue
                motivo = revisar_formato(m)
                if motivo:
                    registrar(f"MENSAJE DESCARTADO: {motivo} ({direccion})")
                    continue
                if m["type"] == "HELLO":
                    procesar_hello(m, direccion)
                elif m["type"] == "PEERS":
                    procesar_peers(m)
                else:
                    procesar_content(m, direccion)
    except OSError:
        pass
    con = conexiones.pop(direccion, None)
    try:
        sock.close()
    except OSError:
        pass
    if con and con["id"]:
        registrar(f"DESCONEXIÓN: {con['id']} ({con['rol']})")


# ---------------------------------------------------------------
# Conexiones
# ---------------------------------------------------------------

def aceptar_conexiones():
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind(("0.0.0.0", config["puerto"]))
    servidor.listen(50)
    registrar(f"Escuchando en el puerto {config['puerto']}")
    while True:
        sock, addr = servidor.accept()
        threading.Thread(target=atender, args=(sock, f"{addr[0]}:{addr[1]}"), daemon=True).start()


def conectar_a(ip, puerto):
    """Marca a otro nodo y, si se cae, vuelve a intentar."""
    endpoint = f"{ip}:{puerto}"
    if endpoint in dialogando:
        return
    dialogando.add(endpoint)

    def ciclo():
        avisado = False
        while True:
            try:
                sock = socket.create_connection((ip, puerto), timeout=5)
                sock.settimeout(None)
            except OSError:
                if not avisado:
                    registrar(f"No se pudo conectar a {endpoint}, sigo intentando")
                    avisado = True
                time.sleep(2)
                continue
            avisado = False
            registrar(f"Conectado a {endpoint}")
            atender(sock, endpoint)
            time.sleep(2)

    threading.Thread(target=ciclo, daemon=True).start()


def mandar_latidos():
    while True:
        time.sleep(config["intervalo_latido"])
        m = {
            "type": "CONTENT", "msg_id": str(uuid.uuid4()), "content_code": "LATIDO",
            "node_id": mi_id, "ttl": config["ttl"], "huella": [mi_id],
            "data": {"tipo": "NODO", "nodo": mi_id, "servicios": {}},
        }
        vistos[m["msg_id"]] = True
        difundir(m)


# ---------------------------------------------------------------
# Topología por HTTP (para consultar con el navegador)
# ---------------------------------------------------------------

class Topologia(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/topologia":
            self.send_error(404)
            return
        vecinos = [c["id"] for c in list(conexiones.values()) if c["rol"] == "node"]
        celulas = [{"id": c["id"], "tipo": c["tipo"]} for c in list(conexiones.values()) if c["rol"] == "cell"]
        cuerpo = json.dumps({"nodo": mi_id, "vecinos": vecinos, "celulas": celulas}, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(cuerpo)

    def log_message(self, *args):
        pass  # sin ruido en la consola


def main():
    global config, mi_id, archivo_log
    if len(sys.argv) < 2:
        sys.exit("Uso: python nodo.py conf/nodo1.json")
    try:
        with open(sys.argv[1], encoding="utf-8") as f:
            config = json.load(f)
        mi_id = config["id"]
        config["puerto"] = int(config["puerto"])
    except (OSError, ValueError, KeyError) as e:
        sys.exit(f"Error leyendo la configuración: {e}")
    config.setdefault("vecinos", [])
    config.setdefault("ttl", 16)
    config.setdefault("intervalo_latido", 2)
    config.setdefault("puerto_http", config["puerto"] + 1000)

    os.makedirs(os.path.join(CARPETA, "logs"), exist_ok=True)
    archivo_log = os.path.join(CARPETA, "logs", f"{mi_id}.log")
    if os.name == "nt":
        os.system(f"title {mi_id}")
    print(f"=== {mi_id} | puerto {config['puerto']} | topología: http://127.0.0.1:{config['puerto_http']}/topologia ===")
    print("Comandos: malla, salir\n")

    threading.Thread(target=aceptar_conexiones, daemon=True).start()
    try:
        servidor_http = HTTPServer(("0.0.0.0", config["puerto_http"]), Topologia)
        threading.Thread(target=servidor_http.serve_forever, daemon=True).start()
    except OSError as e:
        registrar(f"No se pudo abrir el puerto HTTP: {e}")

    for vecino in config["vecinos"]:
        try:
            ip, puerto = vecino.rsplit(":", 1)
            conectar_a(ip, int(puerto))
        except ValueError:
            registrar(f"Vecino mal escrito: {vecino} (debe ser IP:PUERTO)")
    threading.Thread(target=mandar_latidos, daemon=True).start()

    try:
        while True:
            try:
                comando = input().strip().lower()
            except EOFError:
                time.sleep(3600)  # sin consola (segundo plano): solo esperar
                continue
            if comando == "malla":
                for c in list(conexiones.values()):
                    print(f"  {c['rol']:<5} {c['id']} {c['tipo']}")
            elif comando == "salir":
                break
    except KeyboardInterrupt:
        pass
    registrar("Nodo apagado")


if __name__ == "__main__":
    main()
