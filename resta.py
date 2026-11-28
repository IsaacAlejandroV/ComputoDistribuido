# Microservicio de Resta (versión 1)
NOMBRE = "SUB"
VERSION = 1


def ejecutar(datos):
    operandos = datos.get("operandos")
    if not isinstance(operandos, list) or len(operandos) != 2:
        raise ValueError("se necesitan dos operandos")
    a, b = operandos
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        raise ValueError("los operandos deben ser números")
    return a - b
