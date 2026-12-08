## Formato: informe

Para analizar un tema con varios indicadores. Menos de 800 palabras de análisis.

1. Barra de título, título y bajada.
2. **Puntos principales**: hasta seis, de una oración cada uno, el más importante primero. Quien lea solo esto se lleva lo esencial.
3. Secciones, cada una con un título que dice su hallazgo. Cada gráfico o cuadro va precedido por una o dos frases que dicen qué muestra.
4. Glosario de tres a seis términos: siglas e indicadores.
5. Nota metodológica breve: de qué servicios del conector salen los datos, qué supuestos se tomaron y qué quedó afuera.
6. Fuentes y el pie.

Oraciones de 15 a 20 palabras, una idea por párrafo. Contá solo las subas y bajas que importan. Los gráficos y cuadros siguen las reglas comunes; cada uno con su título-hallazgo y su subtítulo.

## Ejemplo armado

Cifras de ejemplo: el IPC de octubre de 2026 según el conector el 07/12/2026. Las de una pieza real salen de una consulta nueva. Es el esqueleto en texto; el HTML usa los tokens de arriba, barra de título en `serie-principal`, `h1` en 36 px y 800, títulos de sección en 20 px y 700 con `filete-fuerte` arriba.

```text
[barra de título]
Los precios al consumidor subieron 2,2% en octubre
IPC, nivel general, total del país. Octubre de 2026.

Puntos principales
- El IPC nacional registró en octubre de 2026 una variación de 2,2% respecto de septiembre.
- La variación mensual subió 0,3 pp: en septiembre había sido de 1,9%.
- En los últimos doce meses, los precios subieron 33,1%; desde diciembre de 2025, 26,3%.
- Vivienda fue la división de mayor aumento, con 4,2%: casi el doble que el nivel general.

Vivienda subió casi el doble que el nivel general
El gráfico ordena las doce divisiones por su variación mensual y marca el nivel general.
[gráfico de barras horizontales: Vivienda 4,2 en serie-principal; nivel general 2,2 en comparacion; el resto en referencia]

Glosario
IPC: índice de precios al consumidor. Variación interanual: respecto del mismo mes del año anterior.
Variación acumulada: desde diciembre del año anterior. pp: puntos porcentuales.

Nota metodológica
Datos del servicio ipc_nacional del Catálogo API-INDEC, base diciembre 2016 = 100. Se usaron las variaciones publicadas, sin recalcular desde los índices.

Fuente: INDEC, Índice de precios al consumidor (IPC). Catálogo API-INDEC, servicio «ipc_nacional». Consulta del 07/12/2026.
Índices AR no es un producto oficial del INDEC ni del BCRA.
Elaborado por [nombre de quien lo arma]
```
