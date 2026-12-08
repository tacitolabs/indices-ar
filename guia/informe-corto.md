## Formato: informe corto

Para dar a conocer un dato nuevo, como un comunicado. Una pantalla, de 150 a 250 palabras.

1. Barra de título y línea de estado: indicador y período, y «Estimación preliminar» si corresponde.
2. Titular-oración con el dato principal.
3. Subtítulo: indicador, región, unidad y período.
4. Hasta tres cifras: para precios, mensual, interanual y acumulada, cada una con su leyenda y, si hace falta, «▲ +0,3 pp».
5. Un gráfico, a veces dos.
6. Hasta tres destacados de una oración cada uno.
7. Notas, fuente, fecha del próximo dato si se conoce, y el pie.

## Ejemplo armado

Cifras de ejemplo: el IPC de octubre de 2026 según el conector el 07/12/2026. Las de una pieza real salen de una consulta nueva. Va en una página con los tokens de arriba.

```html
<style>
.iar :where(h1,p,ul,figure){margin:0;padding:0}.iar ul{list-style:none}
.iar-barra::before{content:"";display:block;width:64px;height:var(--barra-titulo);background:var(--serie-principal);margin-bottom:var(--esp-6)}
.iar-informe{max-width:720px;display:flex;flex-direction:column}
.iar-informe-estado{font-size:13px;font-weight:600;color:var(--tinta-2)}
.iar-informe-titular{font-size:36px;line-height:1.08;font-weight:800;letter-spacing:-.025em;margin-top:var(--esp-2);text-wrap:balance}
.iar-informe-sub{font-size:14px;color:var(--tinta-3);margin-top:var(--esp-2)}
.iar-cifras{margin-top:var(--esp-8);display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:var(--esp-6);font-variant-numeric:tabular-nums lining-nums}
.iar-cifra{display:flex;flex-direction:column;gap:var(--esp-2);border-top:var(--filete-fino) solid var(--filete);padding-top:var(--esp-3)}
.cifra-l{font-size:72px;line-height:1;font-weight:800;letter-spacing:-.04em}.iar-cifra--principal .cifra-l{color:var(--serie-principal)}
.iar-cifra-leyenda{font-size:14px;line-height:1.4;color:var(--tinta-2)}
.iar-dir{font-size:13px;font-weight:600;color:var(--tinta-2)}
.iar-grafico{margin-top:var(--esp-8)}
.iar-titulo{display:flex;flex-direction:column;gap:6px;margin-bottom:var(--esp-3)}
.iar-titulo b{font-size:20px;font-weight:700;line-height:1.2}.iar-titulo span{font-size:14px;color:var(--tinta-3)}
.iar-barras{display:flex;flex-direction:column;gap:var(--esp-2);font-variant-numeric:tabular-nums lining-nums}
.iar-barra-fila{display:grid;grid-template-columns:minmax(0,15em) minmax(0,1fr) 4.5em;gap:var(--esp-3);align-items:center;font-size:14px;line-height:1.3}
.iar-barra-rotulo{color:var(--tinta-2)}.iar-barra-pista{height:14px}.iar-barra-valor{text-align:right;font-weight:700}
.iar-barra-marca{height:100%;min-width:2px;background:var(--serie-principal)}
.iar-barra-fila--comparacion .iar-barra-marca{background:var(--comparacion)}
.iar-barra-fila--referencia .iar-barra-marca{background:var(--referencia)}.iar-barra-fila--referencia .iar-barra-valor{font-weight:400}
.iar-destacados{margin-top:var(--esp-6);border-top:var(--filete-fuerte) solid var(--tinta)}
.iar-destacados li{padding:var(--esp-3) 0;border-bottom:var(--filete-fino) solid var(--filete);font-size:15px}
.iar-pie{margin-top:var(--esp-6);border-top:var(--filete-fuerte) solid var(--tinta);padding-top:var(--esp-4);display:flex;flex-direction:column;gap:var(--esp-2);font-size:12.5px;color:var(--tinta-3)}
.iar-firma{color:var(--tinta-2)}
@media (max-width:640px){.iar-informe-titular{font-size:28px}.iar-cifras{grid-template-columns:1fr}.iar-barra-fila{grid-template-columns:1fr 4.5em}.iar-barra-rotulo{grid-column:1/-1}}
</style>
<body class="iar" style="padding:32px">
<article class="iar-informe iar-barra" aria-label="Informe corto: IPC de octubre de 2026">
<p class="iar-informe-estado">Índice de precios al consumidor · octubre de 2026</p>
<h1 class="iar-informe-titular">La inflación mensual fue de 2,2% en octubre</h1>
<p class="iar-informe-sub">Nivel general, total del país, variación porcentual.</p>
<div class="iar-cifras">
<div class="iar-cifra iar-cifra--principal"><p class="cifra-l">2,2%</p><p class="iar-cifra-leyenda">Mensual, respecto de septiembre</p><p class="iar-dir">▲ +0,3 pp</p></div>
<div class="iar-cifra"><p class="cifra-l">33,1%</p><p class="iar-cifra-leyenda">Interanual, respecto de octubre de 2025</p></div>
<div class="iar-cifra"><p class="cifra-l">26,3%</p><p class="iar-cifra-leyenda">Acumulada desde diciembre de 2025</p></div>
</div>
<figure class="iar-grafico"><figcaption class="iar-titulo"><b>Vivienda subió casi el doble que el nivel general</b><span>IPC por división, total del país, variación mensual en %. Octubre de 2026</span></figcaption>
<div class="iar-barras" role="img" aria-label="Gráfico de barras que muestra que Vivienda subió casi el doble que el nivel general en octubre de 2026: 4,2% contra 2,2%. Le siguen Recreación y cultura (3,3%) y Bienes y servicios varios (2,3%).">
<div class="iar-barra-fila"><span class="iar-barra-rotulo">Vivienda, agua, electricidad, gas y otros combustibles</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:100%"></div></div><span class="iar-barra-valor">4,2</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Recreación y cultura</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:78.6%"></div></div><span class="iar-barra-valor">3,3</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Bienes y servicios varios</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:54.8%"></div></div><span class="iar-barra-valor">2,3</span></div>
<div class="iar-barra-fila iar-barra-fila--comparacion"><span class="iar-barra-rotulo">Nivel general</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:52.4%"></div></div><span class="iar-barra-valor">2,2</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Prendas de vestir y calzado</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:52.4%"></div></div><span class="iar-barra-valor">2,2</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Transporte</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:50%"></div></div><span class="iar-barra-valor">2,1</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Alimentos y bebidas no alcohólicas</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:47.6%"></div></div><span class="iar-barra-valor">2,0</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Comunicación</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:47.6%"></div></div><span class="iar-barra-valor">2,0</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Salud</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:40.5%"></div></div><span class="iar-barra-valor">1,7</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Restaurantes y hoteles</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:35.7%"></div></div><span class="iar-barra-valor">1,5</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Equipamiento y mantenimiento del hogar</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:33.3%"></div></div><span class="iar-barra-valor">1,4</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Educación</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:31%"></div></div><span class="iar-barra-valor">1,3</span></div>
<div class="iar-barra-fila iar-barra-fila--referencia"><span class="iar-barra-rotulo">Bebidas alcohólicas y tabaco</span><div class="iar-barra-pista"><div class="iar-barra-marca" style="width:19%"></div></div><span class="iar-barra-valor">0,8</span></div>
</div></figure>
<ul class="iar-destacados">
<li>La variación mensual subió 0,3 pp respecto de septiembre, cuando fue de 1,9%.</li>
<li>Los servicios aumentaron 2,7% y los bienes, 1,9%.</li>
<li>La de menor aumento fue Bebidas alcohólicas y tabaco (0,8%).</li>
</ul>
<footer class="iar-pie"><p>Fuente: INDEC, Índice de precios al consumidor (IPC), base diciembre 2016 = 100. Catálogo API-INDEC, servicio «ipc_nacional». Consulta del 07/12/2026.</p><p>Índices AR no es un producto oficial del INDEC ni del BCRA.</p><p class="iar-firma">Elaborado por [nombre de quien lo arma]</p></footer>
</article>
</body>
```

Ancho de cada barra: su valor sobre el máximo. La división del título va en `serie-principal`, el nivel general en `comparacion` y el resto en `referencia`. La cifra del titular lleva `.iar-cifra--principal`.
