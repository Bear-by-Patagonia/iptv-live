# iptv-live

Lista internacional de canales IPTV verificada de forma incremental y automática vía GitHub Actions, sin tráfico ni carga sobre servidor propio.

## Enlaces públicos para apps (Winamp, VLC, web, etc.)

- **Lista M3U verificada (`online`):**  
  `https://raw.githubusercontent.com/Bear-by-Patagonia/iptv-live/main/playlist.m3u`
- **Lista M3U extendida (`online` + posibles geo-bloqueados):**  
  `https://raw.githubusercontent.com/Bear-by-Patagonia/iptv-live/main/playlist-geo.m3u`
- **Librería JSON compacta (ideal para apps):**  
  `https://raw.githubusercontent.com/Bear-by-Patagonia/iptv-live/main/library.json`
- **Archivo de versión liviano (para chequear si hay cambios antes de descargar):**  
  `https://raw.githubusercontent.com/Bear-by-Patagonia/iptv-live/main/version.json`

## Cómo funciona

1. **Fuentes:** Parte de `sources/base.m3u` y sincroniza canales nuevos desde `https://iptv-org.github.io/iptv/index.m3u` usando `ETag`.
2. **Rotación incremental:** Cada 12 horas verifica un lote de **1.500 canales** (priorizando los nuevos `pending` y luego los que llevan más tiempo sin verificarse), completando el ciclo completo cada ~5–6 días.
3. **Manejo de geo-bloqueo:** Los streams con `403`/`451` se clasifican aparte en `geo_blocked` en lugar de marcarse muertos, y un enlace solo pasa a `dead` tras 3 fallos consecutivos.
