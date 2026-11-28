# Lanzador: abre las células servidor, las GUI y el gestor sin abrir una consola por cada una.
# Los nodos se levantan aparte (uno por consola) porque ahí se ve el broadcast.
#
# Se corre desde la carpeta celulas:   python lanzador.py
# Pregunta cuántos nodos hay y cuántas células por nodo. Después se queda esperando órdenes:
#   lista          muestra qué procesos están vivos
#   matar CEL_21   cierra ese proceso (sirve para probar la caída de una célula)
#   salir          cierra todo lo que abrió el lanzador

import subprocess
import sys

PUERTO_BASE = 8070          # NODO_1 escucha en el 8071, NODO_2 en el 8072...

procesos = {}               # id de la célula -> proceso


def preguntar_numero(texto, por_defecto):
    respuesta = input(f"{texto} [{por_defecto}]: ").strip()
    if respuesta == "":
        return por_defecto
    return int(respuesta)


def lanzar(programa, id_celula, nodo):
    # cada célula escribe su bitácora en celulas/logs, por eso no necesito ver su salida
    comando = [sys.executable, programa, "--id", id_celula, "--nodo", f"127.0.0.1:{PUERTO_BASE + nodo}"]
    procesos[id_celula] = subprocess.Popen(comando, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    nodos = preguntar_numero("¿Cuántos nodos hay?", 4)
    por_nodo = preguntar_numero("¿Cuántas células servidor por nodo?", 4)

    # células servidor (CEL_11, CEL_12... el primer número es el nodo)
    for n in range(1, nodos + 1):
        for i in range(1, por_nodo + 1):
            lanzar("celula.py", f"CEL_{n}{i}", n)
    print(f"{nodos * por_nodo} células servidor abiertas (vacías)")

    # una GUI por nodo
    for n in range(1, nodos + 1):
        lanzar("gui.py", f"GUI_N{n}", n)
    print(f"{nodos} GUI abiertas")

    # el gestor se conecta al nodo 1
    lanzar("gestor.py", "GESTOR_1", 1)
    print("Gestor abierto")

    print("\nÓrdenes: lista | matar CEL_21 | salir")
    while True:
        try:
            orden = input("> ").split()
        except (EOFError, KeyboardInterrupt):
            orden = ["salir"]

        if len(orden) == 0:
            continue

        if orden[0] == "lista":
            for id_celula, proceso in procesos.items():
                estado = "viva" if proceso.poll() is None else "cerrada"
                print(f"  {id_celula}: {estado}")

        elif orden[0] == "matar" and len(orden) == 2:
            proceso = procesos.get(orden[1])
            if proceso is None:
                print("  no conozco ese id")
            elif proceso.poll() is not None:
                print("  ya estaba cerrada")
            else:
                proceso.kill()
                print(f"  {orden[1]} cerrada")

        elif orden[0] == "salir":
            for proceso in procesos.values():
                if proceso.poll() is None:
                    proceso.kill()
            print("Todo cerrado")
            break

        else:
            print("  no entendí; usa: lista | matar CEL_21 | salir")


main()
