# Gestor de servicios
#
# Es una herramienta de administración: muestra la topología (cada nodo con las
# células conectadas a él y sus servicios) y manda órdenes para dar de alta, de
# baja o cambiar los microservicios de las células.
#
# Los microservicios están en la carpeta microservicios/ (la del proyecto). Al dar
# de alta, el gestor lee el archivo y manda su código dentro del mensaje; la célula
# lo guarda en su carpeta y lo activa. El sistema funciona igual si el gestor está
# cerrado; solo se usa para cargar o cambiar servicios y para ver cómo está todo.
#
# Uso:  python gestor.py --id GESTOR_1 --nodo 127.0.0.1:8071
import argparse
import os
import queue
import time

import red
from red import registrar


class Gestor:
    def __init__(self, mi_id, nodos, config, mostrar):
        self.id = mi_id
        self.mostrar = mostrar        # función para escribir en la pantalla
        self.enlace = red.Enlace(mi_id, "GESTOR", nodos, config, self.al_recibir)
        self.config = config
        self.carpeta = os.path.join(red.CARPETA, config["carpeta_microservicios"])

    def iniciar(self):
        self.enlace.iniciar()

    def al_recibir(self, m):
        # solo me interesan las respuestas a mis órdenes
        if m["content_code"] == "GEN_RES" and m.get("destino") == self.id:
            d = m["data"]
            estado = "OK" if d.get("ok") else "ERROR"
            self.mostrar(registrar("RESPUESTA", f"{d.get('celula')} {d.get('accion')}: {estado} - {d.get('mensaje')}"))

    def topologia(self):
        """Lista de filas (id, tipo, nodo, servicios, estado, segundos desde el último latido)."""
        filas = []
        ahora = time.time()
        for otro_id, info in list(self.enlace.conocidas.items()):
            servicios = ", ".join(f"{s} v{g['version']}" for s, g in info["servicios"].items()) or "-"
            estado = "viva" if self.enlace.esta_viva(otro_id) else "CAÍDA"
            filas.append((otro_id, info["tipo"], info["nodo"], servicios, estado, round(ahora - info["visto"], 1)))
        orden = {"NODO": 0, "SERVIDOR": 1, "GUI": 2, "GESTOR": 3}
        return sorted(filas, key=lambda f: (orden.get(f[1], 9), f[0]))

    def leer_microservicio(self, archivo):
        """Lee el archivo del microservicio. Regresa el código o None si no se pudo."""
        try:
            with open(os.path.join(self.carpeta, os.path.basename(archivo)), encoding="utf-8") as f:
                return f.read()
        except OSError as e:
            self.mostrar(registrar("ERROR", f"no pude leer {archivo}: {e}"))
            return None

    def dar_de_alta(self, celula, archivo):
        codigo = self.leer_microservicio(archivo)
        if codigo is None:
            return
        self.enlace.enviar("GEN_ALTA", {"archivo": archivo, "codigo": codigo}, destino=celula)
        self.mostrar(registrar("ORDEN", f"ALTA de {archivo} en {celula}"))

    def dar_de_baja(self, celula, servicio):
        self.enlace.enviar("GEN_BAJA", {"servicio": servicio}, destino=celula)
        self.mostrar(registrar("ORDEN", f"BAJA de {servicio} en {celula}"))

    def modificar(self, celula, servicio, archivo):
        codigo = self.leer_microservicio(archivo)
        if codigo is None:
            return
        self.enlace.enviar("GEN_MODIF", {"servicio": servicio, "archivo": archivo, "codigo": codigo}, destino=celula)
        self.mostrar(registrar("ORDEN", f"MODIFICAR {servicio} en {celula} con {archivo}"))


def archivos_disponibles(carpeta):
    try:
        return sorted(f for f in os.listdir(carpeta) if f.endswith(".py"))
    except OSError:
        return []


def main():
    import tkinter as tk
    from tkinter import ttk, messagebox

    parser = argparse.ArgumentParser(description="Gestor de servicios")
    parser.add_argument("--id", default="GESTOR_1")
    parser.add_argument("--nodo", nargs="+", required=True, help="IP:PUERTO de uno o más nodos")
    args = parser.parse_args()

    config = red.cargar_config()
    red.iniciar_log(args.id)
    mensajes = queue.Queue()
    gestor = Gestor(args.id, args.nodo, config, mensajes.put)

    root = tk.Tk()
    root.title(f"Gestor de servicios - {args.id}")
    root.geometry("1050x720")

    resumen = tk.Label(root, anchor="w", font=("Segoe UI", 10, "bold"), padx=10, pady=6)
    resumen.pack(fill="x")

    # la topología se ve como árbol: cada nodo con sus células
    columnas = [("tipo", "Tipo", 80), ("nodo", "Nodo", 90), ("servicios", "Servicios activos", 250),
                ("estado", "Estado", 80), ("visto", "Último latido (s)", 120)]
    marco = tk.Frame(root)
    marco.pack(fill="both", expand=True, padx=10)
    tabla = ttk.Treeview(marco, columns=[c[0] for c in columnas], show="tree headings", height=14, selectmode="extended")
    barra = ttk.Scrollbar(marco, command=tabla.yview)
    tabla.configure(yscrollcommand=barra.set)
    tabla.heading("#0", text="Topología (nodo > células)")
    tabla.column("#0", width=250)
    for nombre, titulo, ancho in columnas:
        tabla.heading(nombre, text=titulo)
        tabla.column(nombre, width=ancho, anchor="w")
    tabla.tag_configure("caida", background="#fbdcdc", foreground="#900")
    tabla.tag_configure("nodo", background="#eef3fb")
    barra.pack(side="right", fill="y")
    tabla.pack(side="left", fill="both", expand=True)

    panel = tk.LabelFrame(root, text="Administrar las células seleccionadas (Ctrl o Shift para elegir varias)", padx=10, pady=8)
    panel.pack(fill="x", padx=10, pady=8)
    tk.Label(panel, text="Células:").grid(row=0, column=0, sticky="e")
    celulas_sel = tk.Label(panel, text="(ninguna)", width=28, anchor="w", fg="#036")
    celulas_sel.grid(row=0, column=1, sticky="w")
    tk.Label(panel, text="Servicio activo:").grid(row=0, column=2, sticky="e", padx=(15, 0))
    combo_servicio = ttk.Combobox(panel, width=10, state="readonly")
    combo_servicio.grid(row=0, column=3, padx=5)
    tk.Label(panel, text="Microservicio (archivo):").grid(row=0, column=4, sticky="e", padx=(15, 0))
    combo_archivo = ttk.Combobox(panel, width=20, values=archivos_disponibles(gestor.carpeta))
    combo_archivo.grid(row=0, column=5, padx=5)

    def seleccionadas():
        """Ids de las células servidor vivas que están seleccionadas en la tabla."""
        lista = []
        for iid in tabla.selection():
            tipo, estado = tabla.set(iid, "tipo"), tabla.set(iid, "estado")
            if tipo == "SERVIDOR" and estado == "viva":
                lista.append(iid)
        if not lista:
            messagebox.showinfo("Gestor", "Selecciona una o más células servidor vivas de la tabla.")
        return lista

    def alta():
        celulas = seleccionadas()
        archivo = combo_archivo.get().strip()
        if celulas and not archivo:
            messagebox.showinfo("Gestor", "Elige el archivo del microservicio.")
            return
        for celula in celulas:
            gestor.dar_de_alta(celula, archivo)

    def baja():
        celulas = seleccionadas()
        servicio = combo_servicio.get().strip()
        if celulas and not servicio:
            messagebox.showinfo("Gestor", "Elige el servicio que se va a dar de baja.")
            return
        for celula in celulas:
            gestor.dar_de_baja(celula, servicio)

    def modificar():
        celulas = seleccionadas()
        servicio = combo_servicio.get().strip()
        archivo = combo_archivo.get().strip()
        if celulas and not (servicio and archivo):
            messagebox.showinfo("Gestor", "Elige el servicio activo y el archivo nuevo.")
            return
        for celula in celulas:
            gestor.modificar(celula, servicio, archivo)

    def al_seleccionar(_):
        ids = [i for i in tabla.selection() if tabla.set(i, "tipo") == "SERVIDOR"]
        celulas_sel.config(text=", ".join(ids) if len(ids) <= 2 else f"{len(ids)} células")
        servicios = []
        for i in ids:
            for s in gestor.enlace.conocidas.get(i, {}).get("servicios", {}):
                if s not in servicios:
                    servicios.append(s)
        combo_servicio["values"] = servicios
        combo_servicio.set(servicios[0] if servicios else "")
        combo_archivo["values"] = archivos_disponibles(gestor.carpeta)

    tabla.bind("<<TreeviewSelect>>", al_seleccionar)
    tk.Button(panel, text="Dar de alta", width=14, command=alta).grid(row=1, column=1, pady=8, sticky="w")
    tk.Button(panel, text="Dar de baja", width=14, command=baja).grid(row=1, column=3, pady=8)
    tk.Button(panel, text="Modificar / sustituir", width=20, command=modificar).grid(row=1, column=5, pady=8, sticky="w")

    bitacora = tk.Text(root, height=8, font=("Consolas", 9), state="disabled")
    bitacora.pack(fill="x", padx=10, pady=(0, 10))

    def refrescar():
        filas = gestor.topologia()
        nodos = [f[0] for f in filas if f[1] == "NODO"]
        cuenta = {}
        for fila in filas:
            iid, tipo, nodo, servicios, estado, visto = fila
            etiquetas = ("caida",) if estado == "CAÍDA" else (("nodo",) if tipo == "NODO" else ())
            valores = (tipo, nodo, servicios, estado, visto)
            padre = "" if tipo == "NODO" or nodo not in nodos else nodo     # las células cuelgan de su nodo
            if tabla.exists(iid):
                tabla.item(iid, values=valores, tags=etiquetas)
                tabla.move(iid, padre, "end")
            else:
                tabla.insert(padre, "end", iid=iid, text=iid, values=valores, tags=etiquetas, open=True)
            if tipo == "SERVIDOR" and estado == "viva":
                for servicio in gestor.enlace.conocidas[iid]["servicios"]:
                    cuenta[servicio] = cuenta.get(servicio, 0) + 1
        vivos = sum(1 for f in filas if f[1] == "NODO" and f[4] == "viva")
        celulas = sum(1 for f in filas if f[1] != "NODO" and f[4] == "viva")
        vacias = sum(1 for f in filas if f[1] == "SERVIDOR" and f[4] == "viva" and f[3] == "-")
        texto = "  ".join(f"{s}: {n}" for s, n in sorted(cuenta.items())) or "ninguno"
        resumen.config(text=f"Nodos vivos: {vivos}   Células vivas: {celulas} (servidores vacíos: {vacias})   "
                            f"Servidores por servicio -> {texto}")
        try:
            bitacora.config(state="normal")
            while True:
                bitacora.insert("end", mensajes.get_nowait() + "\n")
                bitacora.see("end")
        except queue.Empty:
            pass
        bitacora.config(state="disabled")
        root.after(1000, refrescar)

    gestor.iniciar()
    refrescar()
    root.protocol("WM_DELETE_WINDOW", lambda: (gestor.enlace.detener(), root.destroy()))
    root.mainloop()


if __name__ == "__main__":
    main()
