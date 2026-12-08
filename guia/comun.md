# Guía de presentación de Índices AR

Cómo armar una pieza con datos del conector en el estilo de Índices AR: sobrio, con un solo color de marca, el bermellón, que señala el dato, y números que se puedan citar. Si el usuario pide otra estética, gana el usuario. Sistema de diseño completo: {LINK_SISTEMA_DE_DISENO}

## Tokens

Pegá esto en el `<head>`. El tema oscuro se activa con el sistema o con `data-theme="dark"` en `<html>`.

```html
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500&family=Public+Sans:wght@400..800&display=swap">
<style>
:root{
 --fondo:#f7f7f7;--superficie:#ececec;--tinta:#121212;--tinta-2:#3d3d3d;--tinta-3:#666666;--filete:#d2d2d2;
 --serie-principal:#c93a17;--comparacion:#1d4f91;--serie-3:var(--tinta);--referencia:#8a8a8a;
 --aviso:#7a5200;--aviso-fondo:#f3e9cc;--sobre-tinta:var(--fondo);
 --sec-1:#d2d2d2;--sec-2:#a8a8a8;--sec-3:#7a7a7a;--sec-4:#4d4d4d;--sec-5:var(--tinta);--div-centro:#e4e4e4;
 --incertidumbre:rgba(138,138,138,.25);
 --font-sans:"Public Sans",system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
 --font-mono:"JetBrains Mono",ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace;
 --font-sans-sistema:system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
 --font-mono-sistema:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace;
 --esp-1:4px;--esp-2:8px;--esp-3:12px;--esp-4:16px;--esp-6:24px;--esp-8:32px;--esp-12:48px;--esp-16:64px;--esp-24:96px;
 --radio-0:0;--radio-1:4px;--radio-pildora:999px;--filete-fino:1px;--filete-fuerte:1.5px;--barra-titulo:8px;
}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){
 --fondo:#121212;--superficie:#1e1e1e;--tinta:#ededed;--tinta-2:#c4c4c4;--tinta-3:#9a9a9a;--filete:#363636;
 --serie-principal:#ff7a52;--comparacion:#9aa5ff;--referencia:#8c8c8c;--aviso:#e3c063;--aviso-fondo:#2b2410;
 --sec-1:#363636;--sec-2:#5c5c5c;--sec-3:#8a8a8a;--sec-4:#b8b8b8;--div-centro:#2a2a2a;--incertidumbre:rgba(140,140,140,.3);
}}
:root[data-theme="dark"]{
 --fondo:#121212;--superficie:#1e1e1e;--tinta:#ededed;--tinta-2:#c4c4c4;--tinta-3:#9a9a9a;--filete:#363636;
 --serie-principal:#ff7a52;--comparacion:#9aa5ff;--referencia:#8c8c8c;--aviso:#e3c063;--aviso-fondo:#2b2410;
 --sec-1:#363636;--sec-2:#5c5c5c;--sec-3:#8a8a8a;--sec-4:#b8b8b8;--div-centro:#2a2a2a;--incertidumbre:rgba(140,140,140,.3);
}
.iar{background:var(--fondo);color:var(--tinta);font-family:var(--font-sans);font-size:16px;line-height:1.5}
.iar table,.iar .tnum,.iar svg text{font-variant-numeric:tabular-nums lining-nums}
</style>
```

Tipografía: Public Sans; JetBrains Mono para prompts. Pesos 400 texto, 700 títulos de gráfico, 800 títulos y cifras; sin cursivas. Tamaños: título de gráfico 20 px, cuerpo 16, subtítulo 14, pie 12,5, cifra destacada 72.

## Reglas comunes

**Cada número con su etiqueta.** Período («octubre de 2026» en texto, «oct-26» en ejes), región o área, indicador (nivel, variación mensual, interanual o acumulada), unidad y fuente. Decí los supuestos que la pregunta no aclara y el mes de cierre de cada serie.

**Cifras en español de Argentina.** Coma decimal (2,2%), punto de miles (12.785,93), `$ 850.000` con espacio de no separación, `USD 1.213,7 M`, porcentaje pegado a la cifra, `10,2 pp` para puntos porcentuales, variaciones con signo y el menos tipográfico (−8,8%), dirección con flecha y signo (▲ +0,3 pp, ▼ −0,4 pp), fecha 25/11/2026, coeficientes con cuatro decimales. Un decimal para tasas; la misma cantidad de decimales en una columna.

**Cada tinta con un solo uso.**
- `tinta`: texto, títulos y cifras.
- `tinta-2`: bajadas, etiquetas y anotaciones. `tinta-3`: fuente, notas y marcas de eje.
- `serie-principal` (bermellón): el dato del título, la cifra principal y la barra de título. Único color de marca: nunca en botones ni adornos, y un solo dato por gráfico.
- `comparacion` (azul profundo): contra qué se compara, como el nivel general frente a una división.
- `referencia` (gris): contexto, como períodos anteriores o el nivel general. Solo en marcas de gráfico.
- `serie-3` (tinta): tercera serie de un gráfico de líneas, siempre punteada.
- `sec-1` a `sec-5`: escala secuencial. Divergente: `serie-principal` y `comparacion` en los extremos y `div-centro` rotulado.
- `incertidumbre`: banda del intervalo de confianza. `aviso` sobre `aviso-fondo`: nota de cuidado.

Filetes en lugar de cajas: `filete-fuerte` en `tinta` bajo encabezados, sobre totales y en el eje; `filete-fino` entre filas. Una barra de 64 × 8 px en `serie-principal` arriba del título principal. Radio cero en los datos. Nunca dependas solo del color: rotulá cada línea al final.

**Gráficos.** Columnas para pocos períodos, líneas para hasta tres series, barras horizontales para ordenar categorías; con más series, paneles chicos con el mismo eje. Partes de un todo en barras, sin tortas. Cuadro para valores exactos u ocho cifras o menos. Eje en cero (en 100 para índices base 100), nunca doble eje. Rotulá solo los valores del título. Provisorio: marcador hueco y asterisco. `aria-label`: «Gráfico de [tipo] que muestra que [título]», con los números principales.

**Signos convencionales del INDEC.** `*` provisorio, `s` secreto estadístico, `…` no disponible a la fecha, `.` no registrado, `-` cero absoluto, `///` no corresponde, `e` estimado por proyección, `i` imputado, `u` calidad inferior. Cada signo que aparece lleva su nota antes de la fuente. Ninguna celda queda vacía, y un redondeo a cero se escribe 0,0.

**El pie.** Toda pieza cierra con la fuente («Fuente: INDEC, …» tal como la trae la respuesta del conector), la línea «Índices AR no es un producto oficial del INDEC ni del BCRA.» y la firma de quien la arma.

**Qué evitar.** Lo que parezca oficial del Estado: escudos, banderas, soles, logos de organismos, celeste. Degradados, sombras, tarjetas con borde, mayúsculas espaciadas, animaciones y fotos. Cifras que no estén en la fuente: si el dato no está, decilo.

## Escritura

**El primer párrafo es el dato.** Indicador, período, variación y referencia, en ese orden: «El IPC nacional registró en octubre de 2026 una variación de 2,2% respecto de septiembre.» Sin introducción antes del número.

**Títulos en dos capas.** Arriba, el hallazgo: una oración con verbo y cifra, de 12 palabras o menos, sin adjetivos. Abajo, el subtítulo: indicador, región, unidad y período, separados por comas. Un gráfico, un hallazgo. Contar partes por encima del promedio no es un hallazgo: siempre las hay. Nombrá el extremo y cuánto se separa («Vivienda subió casi el doble que el nivel general») o contá contra un umbral con sentido, como el mes anterior.

**Verbos.** Usá aumentó, bajó, registró una variación de, se ubicó en, acumuló, aportó 0,3 pp; se aceleró o desaceleró, solo para tasas. Evitá «se observó una suba», «presentó una mejora», gerundios, «se disparó», «récord» sin decir desde cuándo, «alarmante», «histórico».

**Cuánta lectura lleva un dato.** Si el número es la noticia, alcanza con el número. Si agregás lectura, es de uno de tres tipos: qué componente lo explica (la incidencia, o el extremo y cuánto se separa), contra qué se compara (el período anterior, otra región, otra serie) o una salvedad de calidad (provisorio, cambio de metodología). Sin causas que el dato no prueba, sin pronósticos y sin valoraciones. «Debido a» solo con el vínculo demostrado; «significativo» solo en sentido estadístico.

**Diferencias entre tasas en pp**: de 40% a 50% son 10 pp. No restes variaciones publicadas, que vienen redondeadas: «pasó de 1,9% a 2,2%». **Pesos**: nominales o reales, siempre dicho. **Provisorio**: asterisco en el dato, una línea de estado («Dato provisorio, sujeto a revisión») y la fecha del próximo dato si se conoce.
