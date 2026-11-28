# Microservicio de División (versión 1)
NOMBRE = "DIV"
VERSION = 1


def ejecutar(datos):
    operandos = datos.get("operandos")
    if not isinstance(operandos, list) or len(operandos) != 2:
        raise ValueError("se necesitan dos operandos")
    a, b = operandos
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        raise ValueError("los operandos deben ser números")
    if b == 0:
        raise ValueError("división entre cero")
    return a / b
