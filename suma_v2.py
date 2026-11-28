# Microservicio de Suma (versión 2)
# Igual que la versión 1 pero redondea el resultado a 2 decimales.
# Se usa para probar que el gestor puede sustituir un servicio en ejecución.
NOMBRE = "SUM"
VERSION = 2


def ejecutar(datos):
    operandos = datos.get("operandos")
    if not isinstance(operandos, list) or len(operandos) != 2:
        raise ValueError("se necesitan dos operandos")
    a, b = operandos
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        raise ValueError("los operandos deben ser números")
    return round(a + b, 2)
