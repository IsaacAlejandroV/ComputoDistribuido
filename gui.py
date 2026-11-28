# Célula cliente (GUI de la calculadora)
#
# Uso:
#   python gui.py --id GUI_N1 --nodo 127.0.0.1:8071
#   python gui.py --id GUI_T1 --nodo 127.0.0.1:8071 --sin-gui --ops "SUM 3 4" "DIV 8 0"
#
# Cada operación es un "evento" con su folio. La GUI solo muestra lo que
# corresponde a sus propios folios; lo demás que le llega por el broadcast se
# ignora (y se cuenta).
#
# Estados de un evento:
#   INICIO      -> la GUI publicó la solicitud (XXX_REQ)
#   CONFIRMADO  -> llegaron al menos min_ack ACK de servidores distintos
#   PROCESADO   -> llegó la primera respuesta (XXX_RES) y el evento ya estaba confirmado
#   FINALIZADO  -> se cerró la ventana de ACK y se sabe cuáles servidores no confirmaron
#   FALLIDO     -> se acabó el tiempo sin ACK suficientes o sin respuesta
import argparse
import queue
import threading
import time

import red
from red import registrar

SIMBOLOS = {"SUM": "+", "SUB": "-", "MUL": "×", "DIV": "÷"}
CODIGOS = {"+": "SUM", "-": "SUB", "×": "MUL", "÷": "DIV"}


def formato(valor):
    if isinstance(valor, float):
        valor = round(valor, 10)
        if valor.is_integer():
            valor = int(valor)
    return str(valor)


class Cliente:
    def __init__(self, mi_id, nodos, config, avisar=None):
        self.id = mi_id
        self.config = config
        self.avisar = avisar            # la ventana se entera de cada cambio de un evento
        self.eventos = {}               # folio -> datos del evento
        self.contador = int(time.time()) % 100000   # para que un reinicio no repita folios
        self.ajenos = 0
        self.enlace = red.Enlace(mi_id, "GUI", nodos, config, self.al_recibir)

    def iniciar(self):
        self.enlace.iniciar()
        threading.Thread(target=self.vigilar_eventos, daemon=True).start()

    def cambio(self, ev):
        if self.avisar:
            self.avisar(ev)

    def enviar_operacion(self, servicio, a, b):
        self.contador += 1
        folio = f"{self.id}-{self.contador}"
        esperados = self.enlace.con_servicio(servicio)
        ev = {"folio": folio, "servicio": servicio, "operandos": [a, b], "enviado": time.time(),
              "estado": "INICIO", "esperados": esperados, "acks": [], "ausentes": [],
              "ausentes_listos": False, "recibida": False, "resultado": None, "error": None,
              "version": None, "atendio": "", "huella": "", "motivo": ""}
        self.eventos[folio] = ev
        if not esperados:
            registrar("AVISO", f"no conozco ningún servidor de {servicio}; igual publico la solicitud")
        m = self.enlace.enviar(servicio + "_REQ", {"operandos": [a, b]}, folio=folio)
        registrar("INICIO", f"{servicio}_REQ folio={folio} {a} {SIMBOLOS[servicio]} {b} "
                            f"msg_id={m['msg_id'][:8]} esperados={len(esperados)} min_ack={self.config['min_ack']}")
        self.cambio(ev)
        return ev

    # ---------- lo que llega ----------

    def al_recibir(self, m):
        codigo = m["content_code"]
        folio = m.get("folio")
        if codigo.endswith(("_ACK", "_RES")):
            if m.get("destino") == self.id and folio in self.eventos:
                if codigo.endswith("_ACK"):
                    self.recibir_ack(self.eventos[folio], m)
                else:
                    self.recibir_res(self.eventos[folio], m)
                return
        if codigo.endswith(("_REQ", "_ACK", "_RES")):
            self.ajenos += 1
            if self.config["mostrar_ignorados"]:
                registrar("AJENO", f"{codigo} folio={folio} de {m['node_id']} (no es mío, se ignora)")
            self.cambio(None)
        elif self.config["mostrar_ignorados"]:
            registrar("IGNORA", f"{codigo} de {m['node_id']}")

    def recibir_ack(self, ev, m):
        if m["node_id"] in ev["acks"]:
            return
        ev["acks"].append(m["node_id"])
        registrar("ACK", f"folio={ev['folio']} de {m['node_id']} ({len(ev['acks'])} de {len(ev['esperados'])}, mínimo {self.config['min_ack']})")
        if len(ev["acks"]) >= self.config["min_ack"] and ev["estado"] == "INICIO":
            ev["estado"] = "CONFIRMADO"
            registrar("EVENTO", f"folio={ev['folio']} CONFIRMADO con {len(ev['acks'])} ACK")
        self.revisar(ev)

    def recibir_res(self, ev, m):
        if ev["recibida"]:
            registrar("REDUND", f"folio={ev['folio']} otra respuesta de {m['node_id']} (ya tenía la primera)")
            return
        ev["recibida"] = True
        ev["resultado"] = m["data"].get("resultado")
        ev["error"] = m["data"].get("error")
        ev["version"] = m["data"].get("version")
        ev["atendio"] = f"{m['node_id']} v{ev['version']}"
        ev["huella"] = ">".join(m["huella"])
        registrar("RES", f"folio={ev['folio']} de {m['node_id']} huella={ev['huella']}")
        self.revisar(ev)

    def revisar(self, ev):
        # la respuesta solo cuenta cuando el evento ya tiene el mínimo de ACK
        if ev["estado"] == "CONFIRMADO" and ev["recibida"]:
            ev["estado"] = "PROCESADO"
            texto = ev["error"] if ev["error"] else formato(ev["resultado"])
            registrar("EVENTO", f"folio={ev['folio']} PROCESADO -> {texto}")
        self.cambio(ev)

    def vigilar_eventos(self):
        while True:
            time.sleep(0.3)
            ahora = time.time()
            for ev in list(self.eventos.values()):
                if ev["estado"] in ("FINALIZADO", "FALLIDO"):
                    continue
                edad = ahora - ev["enviado"]
                if edad >= self.config["ventana_ack"] and not ev["ausentes_listos"]:
                    ev["ausentes_listos"] = True
                    ev["ausentes"] = [i for i in ev["esperados"] if i not in ev["acks"]]
                    if ev["ausentes"]:
                        registrar("AUSENTE", f"folio={ev['folio']} no confirmaron: {', '.join(ev['ausentes'])}")
                    self.cambio(ev)
                if ev["estado"] == "PROCESADO" and ev["ausentes_listos"]:
                    ev["estado"] = "FINALIZADO"
                    registrar("EVENTO", f"folio={ev['folio']} FINALIZADO ({len(ev['acks'])} ACK de {len(ev['esperados'])})")
                    self.cambio(ev)
                elif edad >= self.config["timeout_respuesta"] and ev["estado"] in ("INICIO", "CONFIRMADO"):
                    ev["estado"] = "FALLIDO"
                    if len(ev["acks"]) < self.config["min_ack"]:
                        ev["motivo"] = f"ACK insuficientes ({len(ev['acks'])} de mínimo {self.config['min_ack']})"
                    else:
                        ev["motivo"] = "no llegó respuesta"
                    registrar("FALLO", f"folio={ev['folio']} FALLIDO: {ev['motivo']}")
                    self.cambio(ev)


# ---------------------------------------------------------------
# Ventana
# ---------------------------------------------------------------

class Ventana:
    def __init__(self, mi_id, nodos, config):
        import tkinter as tk
        from tkinter import ttk
        self.tk = tk
        self.config = config
        self.cola = queue.Queue()
        self.cola_log = queue.Queue()
        self.cliente = Cliente(mi_id, nodos, config, avisar=self.cola.put)
        red.oyente = self.cola_log.put

        self.root = tk.Tk()
        self.root.title(f"Calculadora distribuida - {mi_id}")
        self.root.geometry("1320x600")
        self.root.minsize(900, 520)

        # estado de la calculadora
        self.texto = "0"
        self.primero = None
        self.operacion = None
        self.nuevo = True

        izquierda = tk.Frame(self.root, padx=10, pady=10)
        izquierda.pack(side="left", fill="y")
        self.expresion = tk.Label(izquierda, text="", anchor="e", font=("Segoe UI", 11), fg="#555")
        self.expresion.pack(fill="x")
        self.pantalla = tk.Label(izquierda, text="0", anchor="e", font=("Segoe UI", 28), bg="white",
                                 relief="sunken", width=14, padx=6)
        self.pantalla.pack(fill="x", pady=(0, 8))

        teclas = [["C", "⌫", "±", "÷"], ["7", "8", "9", "×"], ["4", "5", "6", "-"], ["1", "2", "3", "+"], ["0", ".", "="]]
        cuadro = tk.Frame(izquierda)
        cuadro.pack()
        for fila, linea in enumerate(teclas):
            for col, tecla in enumerate(linea):
                boton = tk.Button(cuadro, text=tecla, width=5, height=2, font=("Segoe UI", 13),
                                  command=lambda t=tecla: self.presionar(t))
                if tecla == "=":
                    boton.config(width=11)
                    boton.grid(row=fila, column=col, columnspan=2, padx=2, pady=2)
                else:
                    boton.grid(row=fila, column=col, padx=2, pady=2)

        self.estado = tk.Label(izquierda, text="", justify="left", anchor="w", fg="#333", wraplength=330)
        self.estado.pack(fill="x", pady=(12, 0))

        derecha = ttk.Notebook(self.root)
        derecha.pack(side="right", fill="both", expand=True, padx=(0, 10), pady=10)
        hoja_tabla = tk.Frame(derecha)
        hoja_log = tk.Frame(derecha)
        derecha.add(hoja_tabla, text="Mis solicitudes")
        derecha.add(hoja_log, text="Bitácora de la célula")

        columnas = [("folio", "Folio", 115), ("op", "Operación", 95), ("ack", "ACK", 45), ("estado", "Estado", 105),
                    ("resultado", "Resultado", 200), ("atendio", "Respondió", 150), ("huella", "Huella", 360)]
        self.tabla = ttk.Treeview(hoja_tabla, columns=[c[0] for c in columnas], show="headings")
        for nombre, titulo, ancho in columnas:
            self.tabla.heading(nombre, text=titulo)
            self.tabla.column(nombre, width=ancho, anchor="w", stretch=(nombre == "huella"))
        self.tabla.tag_configure("FALLIDO", background="#fbdcdc")
        self.tabla.tag_configure("FINALIZADO", background="#dff3e0")
        self.tabla.tag_configure("PROCESADO", background="#e8f4fb")
        barra = ttk.Scrollbar(hoja_tabla, command=self.tabla.yview)
        self.tabla.configure(yscrollcommand=barra.set)
        barra.pack(side="right", fill="y")
        self.tabla.pack(side="left", fill="both", expand=True)

        self.bitacora = tk.Text(hoja_log, font=("Consolas", 9), wrap="none", state="disabled")
        self.bitacora.pack(fill="both", expand=True)

        self.root.bind("<Key>", self.teclado)
        self.root.protocol("WM_DELETE_WINDOW", self.cerrar)
        self.cliente.iniciar()
        self.root.after(100, self.procesar_colas)
        self.root.after(1000, self.actualizar_estado)

    # ---------- calculadora ----------

    def presionar(self, t):
        if t.isdigit():
            if self.nuevo:
                self.texto, self.nuevo = "", False
            if len(self.texto) < 15:
                self.texto = (self.texto + t) if self.texto != "0" else t
        elif t == ".":
            if self.nuevo:
                self.texto, self.nuevo = "0", False
            if "." not in self.texto:
                self.texto += "."
        elif t == "C":
            self.texto, self.primero, self.operacion, self.nuevo = "0", None, None, True
            self.expresion.config(text="")
        elif t == "⌫":
            if not self.nuevo:
                self.texto = self.texto[:-1] or "0"
        elif t == "±":
            if self.texto not in ("0", "Error") and not self.nuevo:
                self.texto = self.texto[1:] if self.texto.startswith("-") else "-" + self.texto
        elif t in CODIGOS:
            if self.texto == "Error":
                return
            self.primero, self.operacion, self.nuevo = float(self.texto), CODIGOS[t], True
            self.expresion.config(text=f"{formato(self.primero)} {t}")
        elif t == "=":
            if self.operacion is None or self.nuevo:
                return
            segundo = float(self.texto)
            self.cliente.enviar_operacion(self.operacion, self.primero, segundo)
            self.expresion.config(text=f"{formato(self.primero)} {SIMBOLOS[self.operacion]} {formato(segundo)} =")
            self.operacion, self.nuevo = None, True
        self.pantalla.config(text=self.texto)

    def teclado(self, evento):
        t = {"asterisk": "×", "slash": "÷", "plus": "+", "minus": "-", "period": ".", "comma": ".",
             "Return": "=", "KP_Enter": "=", "equal": "=", "BackSpace": "⌫", "Escape": "C"}.get(evento.keysym, evento.char)
        if t in "0123456789" and t != "" or t in ("×", "÷", "+", "-", ".", "=", "⌫", "C"):
            self.presionar(t)

    # ---------- actualización de la pantalla ----------

    def procesar_colas(self):
        ultimo_resultado = None
        try:
            while True:
                ev = self.cola.get_nowait()
                if ev is None:
                    continue
                self.poner_fila(ev)
                if ev["estado"] in ("PROCESADO", "FINALIZADO") and not ev.get("mostrado"):
                    ev["mostrado"] = True
                    ultimo_resultado = ev
        except queue.Empty:
            pass
        if ultimo_resultado:
            self.mostrar_resultado(ultimo_resultado)

        agregado = False
        try:
            self.bitacora.config(state="normal")
            while True:
                self.bitacora.insert("end", self.cola_log.get_nowait() + "\n")
                agregado = True
        except queue.Empty:
            pass
        if agregado:
            if int(self.bitacora.index("end-1c").split(".")[0]) > 1500:
                self.bitacora.delete("1.0", "300.0")
            self.bitacora.see("end")
        self.bitacora.config(state="disabled")
        self.root.after(100, self.procesar_colas)

    def poner_fila(self, ev):
        a, b = ev["operandos"]
        operacion = f"{formato(a)} {SIMBOLOS[ev['servicio']]} {formato(b)}"
        ack = f"{len(ev['acks'])}/{max(len(ev['esperados']), len(ev['acks']))}"
        if ev["estado"] == "FALLIDO":
            resultado = ev["motivo"]
        elif ev["recibida"]:
            resultado = ("Error: " + ev["error"]) if ev["error"] else formato(ev["resultado"])
        else:
            resultado = "..."
        valores = (ev["folio"], operacion, ack, ev["estado"], resultado, ev["atendio"], ev["huella"])
        if self.tabla.exists(ev["folio"]):
            self.tabla.item(ev["folio"], values=valores, tags=(ev["estado"],))
        else:
            self.tabla.insert("", 0, iid=ev["folio"], values=valores, tags=(ev["estado"],))

    def mostrar_resultado(self, ev):
        if ev["error"]:
            self.texto = "Error"
        else:
            self.texto = formato(ev["resultado"])
        self.nuevo = True
        self.pantalla.config(text=self.texto)

    def actualizar_estado(self):
        lineas = []
        cuenta = {}
        for servicio in SIMBOLOS:
            cuenta[servicio] = len(self.cliente.enlace.con_servicio(servicio))
        lineas.append("Servidores vivos: " + "  ".join(f"{s} {n}" for s, n in cuenta.items()))
        lineas.append(f"Nodo: {self.cliente.enlace.nodo_id or 'sin conexión'}    Mínimo de ACK: {self.config['min_ack']}")
        lineas.append(f"Mensajes ajenos ignorados: {self.cliente.ajenos}")
        self.estado.config(text="\n".join(lineas))
        self.root.after(1000, self.actualizar_estado)

    def ejecutar(self):
        self.root.mainloop()

    def cerrar(self):
        self.cliente.enlace.detener()
        self.root.destroy()


# ---------------------------------------------------------------
# Modo sin ventana (para pruebas desde consola)
# ---------------------------------------------------------------

def modo_consola(mi_id, nodos, config, operaciones, pausa):
    cliente = Cliente(mi_id, nodos, config)
    cliente.iniciar()
    time.sleep(config["intervalo_latido"] + 2)   # espero conexión y latidos
    for texto in operaciones:
        try:
            servicio, a, b = texto.split()
            cliente.enviar_operacion(servicio.upper(), float(a), float(b))
        except (ValueError, KeyError):
            registrar("ERROR", f"operación inválida: {texto!r} (usa por ejemplo \"SUM 3 4\")")
        time.sleep(pausa)
    time.sleep(config["timeout_respuesta"] + 1)
    for ev in cliente.eventos.values():
        valor = ev["error"] or formato(ev["resultado"])
        print(f"RESUMEN folio={ev['folio']} {ev['servicio']} estado={ev['estado']} resultado={valor} "
              f"acks={len(ev['acks'])}/{len(ev['esperados'])} ausentes={ev['ausentes']} atendio={ev['atendio']}")
    print(f"RESUMEN ajenos_ignorados={cliente.ajenos}")
    cliente.enlace.detener()


def main():
    parser = argparse.ArgumentParser(description="Célula cliente (calculadora)")
    parser.add_argument("--id", required=True)
    parser.add_argument("--nodo", nargs="+", required=True, help="IP:PUERTO de uno o más nodos")
    parser.add_argument("--sin-gui", action="store_true", help="modo consola, sin ventana")
    parser.add_argument("--ops", nargs="*", default=[], help="operaciones del modo consola, ej. \"SUM 3 4\"")
    parser.add_argument("--pausa", type=float, default=0.5)
    args = parser.parse_args()

    config = red.cargar_config()
    red.iniciar_log(args.id)
    registrar("INICIO", f"célula cliente {args.id}, nodos {args.nodo}")
    if args.sin_gui:
        modo_consola(args.id, args.nodo, config, args.ops, args.pausa)
    else:
        Ventana(args.id, args.nodo, config).ejecutar()


if __name__ == "__main__":
    main()
