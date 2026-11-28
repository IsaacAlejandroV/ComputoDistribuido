# Parte de red que usan todas las células (servidor, GUI y gestor).
#
# Una célula se conecta a uno o más nodos, manda sus mensajes CONTENT y recibe
# lo que el nodo le reenvía. Aquí también está la tabla de células conocidas,
# que se llena con los LATIDO que mandan todos (así cada célula sabe quién está
# vivo sin depender de un componente central).
import datetime
import json
import os
import socket
import sys
import threading
import time
import uuid

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

CARPETA = os.path.dirname(os.path.abspath(__file__))
MAX_VISTOS = 5000

archivo_log = None
candado_log = threading.Lock()
oyente = None     # si la GUI pone aquí una función, recibe cada línea de la bitácora


def cargar_config():
    config = {
        "ttl": 16, "carpeta_microservicios": "../microservicios", "intervalo_latido": 2,
        "tiempo_caida": 6, "copias_minimas": 3, "espera_por_turno": 3,
        "vigencia_reclamo": 20, "max_clones": 3, "min_ack": 2, "ventana_ack": 2,
        "timeout_respuesta": 6, "mostrar_ignorados": True,
    }
    try:
        with open(os.path.join(CARPETA, "config.json"), encoding="utf-8") as f:
            config.update(json.load(f))
    except (OSError, ValueError) as e:
        print(f"[!] No se pudo leer config.json ({e}), uso valores por defecto")
    return config


def iniciar_log(mi_id):
    global archivo_log
    os.makedirs(os.path.join(CARPETA, "logs"), exist_ok=True)
    archivo_log = os.path.join(CARPETA, "logs", f"{mi_id}.log")
    if os.name == "nt":
        os.system(f"title {mi_id}")


def registrar(evento, detalle=""):
    hora = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
    linea = f"[{hora}] {evento:<8} {detalle}"
    with candado_log:
        print(linea, flush=True)
        if archivo_log:
            with open(archivo_log, "a", encoding="utf-8") as f:
                f.write(linea + "\n")
    if oyente:
        oyente(linea)
    return linea


class Enlace:
    def __init__(self, mi_id, tipo, nodos, config, al_recibir, servicios=None):
        self.id = mi_id
        self.tipo = tipo                # "SERVIDOR", "GUI" o "GESTOR"
        self.nodos = nodos              # lista de "ip:puerto"
        self.config = config
        self.al_recibir = al_recibir    # función que recibe cada mensaje CONTENT
        self.servicios = servicios      # función que dice qué servicios tengo activos
        self.conexiones = {}            # "ip:puerto" -> socket
        self.nodo_id = None             # id del nodo al que estoy conectado
        self.vistos = {}
        self.conocidas = {}             # id -> {"tipo", "nodo", "servicios", "visto"}
        self.candado_envio = threading.Lock()
        self.activo = True

    def iniciar(self):
        for direccion in self.nodos:
            threading.Thread(target=self.mantener_conexion, args=(direccion,), daemon=True).start()
        threading.Thread(target=self.mandar_latidos, daemon=True).start()

    def detener(self):
        self.activo = False
        for s in list(self.conexiones.values()):
            try:
                s.close()
            except OSError:
                pass

    # ---------- conexión con el nodo ----------

    def mantener_conexion(self, direccion):
        ip, puerto = direccion.rsplit(":", 1)
        while self.activo:
            try:
                s = socket.create_connection((ip, int(puerto)), timeout=5)
                s.settimeout(None)
            except OSError:
                registrar("ERROR", f"No hay conexión con el nodo {direccion}, reintento en 2 s")
                time.sleep(2)
                continue
            self.conexiones[direccion] = s
            registrar("CONEXION", f"Conectado al nodo {direccion}")
            self.mandar_crudo(s, {"type": "HELLO", "node_id": self.id, "role": "cell", "cell_type": self.tipo})
            self.leer(s)
            self.conexiones.pop(direccion, None)
            if self.activo:
                registrar("CONEXION", f"Se perdió la conexión con {direccion}")

    def leer(self, s):
        pendiente = b""
        while self.activo:
            try:
                datos = s.recv(4096)
            except OSError:
                break
            if not datos:
                break
            pendiente += datos
            while b"\n" in pendiente:
                linea, pendiente = pendiente.split(b"\n", 1)
                if linea.strip():
                    self.recibir(linea.decode("utf-8", errors="replace"))

    def mandar_crudo(self, s, mensaje):
        try:
            with self.candado_envio:
                s.sendall((json.dumps(mensaje) + "\n").encode("utf-8"))
            return True
        except OSError:
            return False

    # ---------- recibir ----------

    def recibir(self, texto):
        try:
            m = json.loads(texto)
        except ValueError:
            registrar("DESCARTE", "llegó algo que no es JSON")
            return
        if not isinstance(m, dict):
            return
        if m.get("type") == "HELLO":
            self.nodo_id = m.get("node_id")   # así sé a qué nodo estoy conectado
            return
        if m.get("type") != "CONTENT":
            return
        for campo in ("msg_id", "content_code", "node_id"):
            if not isinstance(m.get(campo), str):
                registrar("DESCARTE", f"mensaje sin {campo}")
                return
        if not isinstance(m.get("data"), dict):
            registrar("DESCARTE", f"{m['content_code']} sin data")
            return

        # si ya lo vi (por ejemplo conectado a dos nodos) lo ignoro
        if m["msg_id"] in self.vistos:
            return
        self.vistos[m["msg_id"]] = True
        if len(self.vistos) > MAX_VISTOS:
            del self.vistos[next(iter(self.vistos))]

        if m["content_code"] == "LATIDO":
            d = m["data"]
            self.conocidas[m["node_id"]] = {
                "tipo": d.get("tipo", "?"), "nodo": d.get("nodo", "?"),
                "servicios": d.get("servicios", {}), "visto": time.time(),
            }
            return
        try:
            self.al_recibir(m)
        except Exception as e:
            registrar("ERROR", f"falló al procesar {m['content_code']}: {e}")

    # ---------- enviar ----------

    def enviar(self, codigo, datos, **extra):
        """Publica un mensaje nuevo. Los campos extra (folio, destino, huella...) van tal cual."""
        m = {
            "type": "CONTENT", "msg_id": str(uuid.uuid4()), "content_code": codigo,
            "node_id": self.id, "cell_type": self.tipo, "ttl": self.config["ttl"],
            "huella": [self.id], "data": datos,
        }
        m.update(extra)
        self.vistos[m["msg_id"]] = True    # si me regresa, ya lo conozco
        enviados = 0
        for s in list(self.conexiones.values()):
            if self.mandar_crudo(s, m):
                enviados += 1
        if enviados == 0 and codigo != "LATIDO":
            registrar("ERROR", f"{codigo} no se pudo enviar: no hay conexión con ningún nodo")
        return m

    def mandar_latidos(self):
        while self.activo:
            servicios = self.servicios() if self.servicios else {}
            datos = {"tipo": self.tipo, "nodo": self.nodo_id or "?", "servicios": servicios}
            # también me anoto yo mismo en mi tabla
            self.conocidas[self.id] = dict(datos, visto=time.time())
            self.enviar("LATIDO", datos)
            time.sleep(self.config["intervalo_latido"])

    # ---------- tabla de células ----------

    def esta_viva(self, otro_id):
        info = self.conocidas.get(otro_id)
        return info is not None and time.time() - info["visto"] <= self.config["tiempo_caida"]

    def con_servicio(self, servicio):
        """Ids de las células servidor vivas que tienen activo ese servicio."""
        lista = []
        for otro_id, info in list(self.conocidas.items()):
            if info["tipo"] == "SERVIDOR" and servicio in info["servicios"] and self.esta_viva(otro_id):
                lista.append(otro_id)
        return sorted(lista)
