# Célula servidor
#
# Este programa no sabe sumar, restar, multiplicar ni dividir. La célula nace
# vacía y el gestor le manda los microservicios por el Campo de Datos (el código
# viaja dentro del mensaje). La célula los guarda en su propia carpeta
# (datos/<id>/microservicios), los anota en su configuración (servicios.json)
# y los carga en memoria. Si se reinicia, vuelve a cargar lo que tenía anotado.
#
# Uso:
#   python celula.py --id CEL_01 --nodo 127.0.0.1:8071
#
# Qué hace la célula:
#  1. Atiende solicitudes XXX_REQ de los servicios que tiene activos:
#     manda un XXX_ACK y después la respuesta XXX_RES (con el mismo folio).
#  2. Recibe del gestor las órdenes GEN_ALTA, GEN_BAJA y GEN_MODIF.
#  3. Vigila los latidos de las demás. Si bajan de 3 las células vivas de un
#     servicio, las que lo tienen clonan una nueva (de una en una).
import argparse
import json
import os
import subprocess
import sys
import threading
import time
import types
import uuid

import red
from red import registrar


class CelulaServidor:
    def __init__(self, mi_id, nodos, config):
        self.id = mi_id
        self.nodos = nodos
        self.config = config
        self.carpeta = os.path.join(red.CARPETA, "datos", mi_id)
        self.carpeta_gens = os.path.join(self.carpeta, "microservicios")
        self.archivo_config = os.path.join(self.carpeta, "servicios.json")
        self.genes = {}          # servicio -> {"modulo", "archivo", "version", "codigo"}
        self.folios = {}         # folios que ya atendí
        self.caidas = set()      # células que ya di por caídas
        self.perdidas = {}       # servicio -> {id caído: hora en que lo detecté}
        self.reclamos = []       # clones que alguien anunció que ya van en camino
        self.clones_lanzados = 0
        self.sin_conexion = False    # True si me quedé sin ningún nodo
        self.enlace = red.Enlace(mi_id, "SERVIDOR", nodos, config, self.al_recibir, self.servicios_activos)

    def servicios_activos(self):
        return {s: {"version": g["version"], "archivo": g["archivo"]} for s, g in list(self.genes.items())}

    # ---------- microservicios ----------

    def cargar_gen(self, archivo, codigo):
        """Ejecuta el código del microservicio y revisa que traiga lo necesario. Regresa (módulo, error)."""
        modulo = types.ModuleType("gen_" + archivo[:-3])
        try:
            exec(compile(codigo, archivo, "exec"), modulo.__dict__)    # aquí se ejecuta el código recibido
        except Exception as e:
            return None, f"el microservicio no se pudo cargar: {e}"
        if not isinstance(getattr(modulo, "NOMBRE", None), str) or not callable(getattr(modulo, "ejecutar", None)):
            return None, "el archivo no define NOMBRE y ejecutar()"
        if not hasattr(modulo, "VERSION"):
            return None, "el archivo no define VERSION"
        return modulo, None

    def guardar(self):
        """Deja en disco los archivos de los servicios activos y la lista en servicios.json."""
        os.makedirs(self.carpeta_gens, exist_ok=True)
        for gen in self.genes.values():
            with open(os.path.join(self.carpeta_gens, gen["archivo"]), "w", encoding="utf-8") as f:
                f.write(gen["codigo"])
        with open(self.archivo_config, "w", encoding="utf-8") as f:
            json.dump({"genes": [g["archivo"] for g in self.genes.values()]}, f, indent=4)

    def borrar_archivo(self, archivo):
        try:
            os.remove(os.path.join(self.carpeta_gens, archivo))
        except OSError:
            pass

    def dar_de_alta(self, archivo, codigo):
        archivo = os.path.basename(str(archivo))      # basename: no se sale de la carpeta
        codigo = str(codigo)
        if not archivo.endswith(".py") or not codigo.strip():
            return False, "falta el nombre del archivo (.py) o el código"
        modulo, error = self.cargar_gen(archivo, codigo)
        if error:
            return False, error
        if modulo.NOMBRE in self.genes:
            return False, f"el servicio {modulo.NOMBRE} ya está activo (usa modificar)"
        self.genes[modulo.NOMBRE] = {"modulo": modulo, "archivo": archivo, "version": modulo.VERSION, "codigo": codigo}
        self.guardar()
        return True, f"servicio {modulo.NOMBRE} v{modulo.VERSION} guardado y activo"

    def dar_de_baja(self, servicio):
        if servicio not in self.genes:
            return False, f"el servicio {servicio} no está activo"
        gen = self.genes.pop(servicio)
        self.borrar_archivo(gen["archivo"])
        self.guardar()
        return True, f"servicio {servicio} eliminado de la célula"

    def modificar(self, servicio, archivo, codigo):
        if servicio not in self.genes:
            return False, f"el servicio {servicio} no está activo (usa alta)"
        archivo = os.path.basename(str(archivo))
        codigo = str(codigo)
        if not archivo.endswith(".py") or not codigo.strip():
            return False, "falta el nombre del archivo (.py) o el código"
        modulo, error = self.cargar_gen(archivo, codigo)
        if error:
            return False, error + " (se conserva la versión anterior)"
        if modulo.NOMBRE != servicio:
            return False, f"el archivo es del servicio {modulo.NOMBRE}, no de {servicio}"
        anterior = self.genes[servicio]
        if anterior["archivo"] != archivo:
            self.borrar_archivo(anterior["archivo"])
        self.genes[servicio] = {"modulo": modulo, "archivo": archivo, "version": modulo.VERSION, "codigo": codigo}
        self.guardar()
        return True, f"servicio {servicio} cambió de v{anterior['version']} a v{modulo.VERSION}"

    def cargar_configuracion(self):
        """Al arrancar: si la célula ya tenía servicios anotados los vuelve a cargar; si no, queda vacía."""
        if not os.path.isfile(self.archivo_config):
            registrar("GEN", "arranqué vacía, espero microservicios del gestor")
            return
        try:
            with open(self.archivo_config, encoding="utf-8") as f:
                archivos = json.load(f)["genes"]
        except (OSError, ValueError, KeyError) as e:
            registrar("ERROR", f"no pude leer servicios.json: {e}")
            return
        for archivo in archivos:
            try:
                with open(os.path.join(self.carpeta_gens, archivo), encoding="utf-8") as f:
                    codigo = f.read()
            except OSError as e:
                registrar("ERROR", f"no pude leer {archivo}: {e}")
                continue
            ok, mensaje = self.dar_de_alta(archivo, codigo)
            registrar("GEN", ("cargado de mi configuración: " if ok else "ERROR: ") + mensaje)
        if not self.genes:
            registrar("GEN", "arranqué vacía, espero microservicios del gestor")

    # ---------- mensajes que llegan ----------

    def al_recibir(self, m):
        codigo = m["content_code"]
        if codigo.endswith("_REQ"):
            servicio = codigo[:-4]
            if servicio in self.genes:
                self.atender(m, servicio)
                return
        elif codigo in ("GEN_ALTA", "GEN_BAJA", "GEN_MODIF") and m.get("destino") == self.id:
            self.ejecutar_orden(m)
            return
        elif codigo == "CLON_RECLAMO":
            self.anotar_reclamo(m)
            return
        if self.config["mostrar_ignorados"]:
            registrar("IGNORA", f"{codigo} folio={m.get('folio', '-')} de {m['node_id']} (no es para mí)")

    def atender(self, m, servicio):
        folio = m.get("folio")
        if not isinstance(folio, str):
            registrar("DESCARTE", f"{m['content_code']} sin folio")
            return
        if folio in self.folios:
            registrar("IGNORA", f"folio {folio} repetido, ya lo atendí")
            return
        self.folios[folio] = True
        if len(self.folios) > 5000:
            del self.folios[next(iter(self.folios))]

        gui = m["node_id"]
        huella = m["huella"] + [self.id]
        registrar("RX", f"{m['content_code']} folio={folio} de {gui} huella={'>'.join(m['huella'])}")

        # primero confirmo que recibí la solicitud
        self.enlace.enviar(servicio + "_ACK", {}, folio=folio, destino=gui, huella=huella)
        registrar("ACK", f"{servicio}_ACK folio={folio} para {gui}")

        gen = self.genes.get(servicio)
        if gen is None:      # el gestor lo dio de baja justo ahora
            return
        resultado, error = None, None
        try:
            resultado = gen["modulo"].ejecutar(m["data"])
        except Exception as e:
            error = str(e)
        datos = {"resultado": resultado, "error": error, "version": gen["version"]}
        self.enlace.enviar(servicio + "_RES", datos, folio=folio, destino=gui, huella=huella)
        registrar("RES", f"{servicio}_RES folio={folio} resultado={resultado if error is None else 'ERROR: ' + error}")

    def ejecutar_orden(self, m):
        codigo = m["content_code"]
        datos = m["data"]
        # en la bitácora solo el nombre, no todo el código del microservicio
        registrar("GESTOR", f"{codigo} {datos.get('servicio', '')} {datos.get('archivo', '')} (pedido por {m['node_id']})")
        if codigo == "GEN_ALTA":
            ok, mensaje = self.dar_de_alta(datos.get("archivo", ""), datos.get("codigo", ""))
        elif codigo == "GEN_BAJA":
            ok, mensaje = self.dar_de_baja(str(datos.get("servicio", "")))
        else:
            ok, mensaje = self.modificar(str(datos.get("servicio", "")), datos.get("archivo", ""), datos.get("codigo", ""))
        registrar("GESTOR", ("OK: " if ok else "ERROR: ") + mensaje)
        respuesta = {"celula": self.id, "accion": codigo, "ok": ok, "mensaje": mensaje}
        self.enlace.enviar("GEN_RES", respuesta, destino=m["node_id"])

    # ---------- autorrecuperación ----------

    def anotar_reclamo(self, m):
        """Alguien avisó que va a clonar. Lo anoto para no clonar yo también."""
        datos = m["data"]
        self.reclamos.append({"servicio": datos["servicio"], "id_nuevo": datos["id_nuevo"],
                              "reemplaza": datos["reemplaza"], "hasta": time.time() + self.config["vigencia_reclamo"]})
        self.perdidas.get(datos["servicio"], {}).pop(datos["reemplaza"], None)
        registrar("CLON", f"{m['node_id']} clonará {datos['servicio']} como {datos['id_nuevo']} (reemplaza a {datos['reemplaza']})")

    def vigilar(self):
        """Hilo que revisa cada segundo si se cayó alguien y si hay que clonar."""
        while True:
            time.sleep(1)
            try:
                self.revisar_caidas()
                self.revisar_reclamos()
                self.revisar_recuperacion()
            except Exception as e:
                registrar("ERROR", f"falla en la vigilancia: {e}")

    def revisar_caidas(self):
        # si me quedé sin conexión con todos mis nodos no sé si los demás cayeron o fui yo
        # el desconectado; en ese caso no doy a nadie por caído (ni clono)
        if not self.enlace.conexiones:
            self.sin_conexion = True
            return
        if self.sin_conexion:
            self.sin_conexion = False
            registrar("CONEXION", "volví a tener nodo, doy tiempo a que lleguen latidos nuevos")
            for info in self.enlace.conocidas.values():
                info["visto"] = time.time()
        for otro_id, info in list(self.enlace.conocidas.items()):
            viva = self.enlace.esta_viva(otro_id)
            if not viva and otro_id not in self.caidas:
                self.caidas.add(otro_id)
                registrar("CAIDA", f"{otro_id} ({info['tipo']}) dejó de mandar latidos, servicios: {list(info['servicios'])}")
                if info["tipo"] == "SERVIDOR":
                    for servicio in info["servicios"]:
                        self.perdidas.setdefault(servicio, {})[otro_id] = time.time()
            elif viva and otro_id in self.caidas:
                self.caidas.discard(otro_id)        # regresó
                registrar("REGRESO", f"{otro_id} volvió a mandar latidos")
                for lista in self.perdidas.values():
                    lista.pop(otro_id, None)

    def revisar_reclamos(self):
        """Si un clon anunciado nunca apareció, su lugar vuelve a quedar pendiente."""
        ahora = time.time()
        for r in list(self.reclamos):
            if self.enlace.esta_viva(r["id_nuevo"]):
                self.reclamos.remove(r)        # ya llegó, ahora cuenta como célula viva
            elif ahora > r["hasta"]:
                self.reclamos.remove(r)
                registrar("CLON", f"el clon {r['id_nuevo']} no apareció, vuelvo a considerar la pérdida de {r['reemplaza']}")
                self.perdidas.setdefault(r["servicio"], {})[r["reemplaza"]] = ahora

    def revisar_recuperacion(self):
        if self.sin_conexion:
            return
        ahora = time.time()
        minimo = self.config["copias_minimas"]
        for servicio in list(self.genes):
            pendientes = self.perdidas.get(servicio, {})
            if not pendientes:
                continue
            vivas = self.enlace.con_servicio(servicio)

            # se clona de una en una: si ya hay un clon en camino espero a que aparezca
            if any(r["servicio"] == servicio for r in self.reclamos):
                continue

            # mientras haya el mínimo de células vivas el servicio sigue y no se clona
            if len(vivas) >= minimo:
                registrar("CLON", f"{servicio}: hay {len(vivas)} vivas (mínimo {minimo}), no hace falta clonar")
                pendientes.clear()
                continue

            # turno: la célula con el id menor clona primero y las demás esperan más
            turno = vivas.index(self.id) if self.id in vivas else len(vivas)
            perdido, desde = sorted(pendientes.items(), key=lambda p: p[1])[0]
            if ahora - desde < turno * self.config["espera_por_turno"]:
                continue
            if self.clones_lanzados >= self.config["max_clones"]:
                registrar("CLON", f"{servicio}: ya llegué a mi límite de {self.config['max_clones']} clones, no clono más")
                pendientes.clear()
                continue
            self.clonar(servicio, perdido, len(vivas), minimo)

    def clonar(self, servicio, perdido, vivas, minimo):
        id_nuevo = f"{servicio}_CLON_{uuid.uuid4().hex[:4]}"
        registrar("CLON", f"{servicio}: solo hay {vivas} vivas (mínimo {minimo}), clono para reemplazar a {perdido} -> {id_nuevo}")
        # aviso a todas para que no clonen lo mismo
        self.enlace.enviar("CLON_RECLAMO", {"servicio": servicio, "id_nuevo": id_nuevo, "reemplaza": perdido})
        self.anotar_reclamo({"node_id": self.id, "data": {"servicio": servicio, "id_nuevo": id_nuevo, "reemplaza": perdido}})

        # al clon le dejo en su carpeta el mismo microservicio que tengo yo y su servicios.json;
        # cuando arranque lo carga solo
        gen = self.genes[servicio]
        carpeta_clon = os.path.join(red.CARPETA, "datos", id_nuevo)
        comando = [sys.executable, os.path.join(red.CARPETA, "celula.py"), "--id", id_nuevo, "--nodo", *self.nodos]
        try:
            os.makedirs(os.path.join(carpeta_clon, "microservicios"), exist_ok=True)
            with open(os.path.join(carpeta_clon, "microservicios", gen["archivo"]), "w", encoding="utf-8") as f:
                f.write(gen["codigo"])
            with open(os.path.join(carpeta_clon, "servicios.json"), "w", encoding="utf-8") as f:
                json.dump({"genes": [gen["archivo"]]}, f, indent=4)
            if os.name == "nt":
                subprocess.Popen(comando, cwd=red.CARPETA, creationflags=subprocess.CREATE_NEW_CONSOLE)
            else:
                subprocess.Popen(comando, cwd=red.CARPETA, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.clones_lanzados += 1
        except OSError as e:
            registrar("ERROR", f"no se pudo lanzar el clon: {e}")

    # ---------- arranque ----------

    def iniciar(self):
        self.enlace.iniciar()
        self.cargar_configuracion()
        threading.Thread(target=self.vigilar, daemon=True).start()


def main():
    parser = argparse.ArgumentParser(description="Célula servidor")
    parser.add_argument("--id", required=True)
    parser.add_argument("--nodo", nargs="+", required=True, help="IP:PUERTO de uno o más nodos")
    args = parser.parse_args()

    config = red.cargar_config()
    red.iniciar_log(args.id)
    celula = CelulaServidor(args.id, args.nodo, config)
    registrar("INICIO", f"célula servidor {args.id}, nodos {args.nodo}")
    celula.iniciar()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    celula.enlace.detener()


if __name__ == "__main__":
    main()
