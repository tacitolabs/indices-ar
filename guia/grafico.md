## Formato: gráfico suelto

Para responder una pregunta con un dato y su contexto. Una sola pieza, en este orden:

1. Título con el hallazgo.
2. Subtítulo: indicador, región, unidad y período.
3. El gráfico, con los valores del título rotulados. Si el dato pide un valor exacto o son ocho cifras o menos sin patrón, un cuadro.
4. Notas de los signos convencionales que aparecen.
5. Fuente y el pie.

## Ejemplo armado

Cifras de ejemplo: el IPC de octubre de 2026 según el conector el 07/12/2026. Las de una pieza real salen de una consulta nueva. Va en una página con los tokens de arriba. La división del título va en `serie-principal`, el nivel general en `comparacion` y el resto en `referencia`.

```html
<style>
.iar :where(p,figure){margin:0}
.iar-grafico{max-width:720px}
.iar-titulo{display:flex;flex-direction:column;gap:6px;margin-bottom:var(--esp-3)}
.iar-titulo b{font-size:20px;font-weight:700;line-height:1.2}.iar-titulo span{font-size:14px;color:var(--tinta-3)}
.iar-barras{display:flex;flex-direction:column;gap:var(--esp-2);font-variant-numeric:tabular-nums lining-nums}
.iar-barra-fila{display:grid;grid-template-columns:minmax(0,15em) minmax(0,1fr) 4.5em;gap:var(--esp-3);align-items:center;font-size:14px;line-height:1.3}
.iar-barra-rotulo{color:var(--tinta-2)}.iar-barra-pista{height:14px}.iar-barra-valor{text-align:right;font-weight:700}
.iar-barra-marca{height:100%;min-width:2px;background:var(--serie-principal)}
.c .iar-barra-marca{background:var(--comparacion)}.r .iar-barra-marca{background:var(--referencia)}.r .iar-barra-valor{font-weight:400}
.iar-pie{margin-top:var(--esp-4);border-top:var(--filete-fuerte) solid var(--tinta);padding-top:var(--esp-3);font-size:12.5px;color:var(--tinta-3)}
</style>
<figure class="iar iar-grafico" style="padding:32px">
<figcaption class="iar-titulo"><b>Vivienda fue la división de mayor aumento en octubre, con 4,2%</b><span>IPC por división, total del país, variación mensual en %. Octubre de 2026</span></figcaption>
<div class="iar-barras" role="img" aria-label="Gráfico de barras que muestra que Vivienda fue la división de mayor aumento en octubre de 2026, con 4,2%, frente a 2,2% del nivel general.">
<div class="iar-barra-fila"><span class="iar-barra-rotulo">Vivienda, agua, electricidad, gas y otros combustibles</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:100%"></div></div><span class="iar-barra-valor">4,2</span></div>
<div class="iar-barra-fila r"><span class="iar-barra-rotulo">Recreación y cultura</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:78.6%"></div></div><span class="iar-barra-valor">3,3</span></div>
<div class="iar-barra-fila r"><span class="iar-barra-rotulo">Bienes y servicios varios</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:54.8%"></div></div><span class="iar-barra-valor">2,3</span></div>
<div class="iar-barra-fila c"><span class="iar-barra-rotulo">Nivel general</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:52.4%"></div></div><span class="iar-barra-valor">2,2</span></div>
<div class="iar-barra-fila r"><span class="iar-barra-rotulo">Transporte</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:50%"></div></div><span class="iar-barra-valor">2,1</span></div>
<div class="iar-barra-fila r"><span class="iar-barra-rotulo">Alimentos y bebidas no alcohólicas</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:47.6%"></div></div><span class="iar-barra-valor">2,0</span></div>
<div class="iar-barra-fila r"><span class="iar-barra-rotulo">Bebidas alcohólicas y tabaco</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:19%"></div></div><span class="iar-barra-valor">0,8</span></div>
</div>
<div class="iar-pie"><p>Seis de las doce divisiones. Fuente: INDEC, Índice de precios al consumidor (IPC). Catálogo API-INDEC, servicio «ipc_nacional».</p><p>Índices AR no es un producto oficial del INDEC ni del BCRA. Elaborado por [nombre de quien lo arma].</p></div>
</figure>
```
