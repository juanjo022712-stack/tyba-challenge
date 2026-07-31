# Tyba Data Engineering — Pipeline de Movimientos Financieros

Solución al Take-Home de Data Engineering. El pipeline ingiere los cortes
diarios de movimientos financieros (`movimientos_dia_T.parquet` y
`movimientos_dia_T1.parquet`), aplica reglas de calidad y normalización, y los
consolida de forma **evolutiva** en DuckDB usando **SCD Tipo 2**, manteniendo
trazabilidad completa de registros nuevos, corregidos y eliminados entre cortes.

## Arquitectura

- **Lenguaje:** Python 3.11
- **Motor / destino:** DuckDB (persistida en `data/output/tyba.duckdb`)
- **Procesamiento:** lectura nativa `read_parquet` + transformaciones **en SQL**
  (set-based), pensadas para escalar a millones de filas sin cargar todo a memoria.
- **Contenedores:** Docker + Docker Compose
- **CI:** GitHub Actions (ruff + pytest con cobertura, matriz de Python)

```
src/
  pipeline.py     # ingesta, limpieza (SQL), identidad y lógica SCD2
  analytics.py    # capa semántica: insights agregados sobre el histórico activo
tests/
  test_pipeline.py, test_analytics.py
docs/
  DECISIONS.md    # decisiones de diseño y calidad de datos (el "por qué")
```

## Cómo correr

Requiere Docker. Desde la raíz del repo:

```bash
docker compose up --build
```

Esto levanta el contenedor, procesa `T` y `T1`, y genera los resultados en
`data/output/`:

- `tyba.duckdb` — base de datos con la tabla `movimientos_historicos` (SCD2).
- `insights.md` — reporte analítico en Markdown.

> El pipeline es **idempotente**: volver a correr `docker compose up` no
> reprocesa cortes ya aplicados. Para reconstruir desde cero, borra
> `data/output/tyba.duckdb`.

### Desarrollo local (sin Docker)

```bash
pip install -r requirements-dev.txt
python src/pipeline.py          # corre el pipeline
ruff check src tests            # lint
pytest tests --cov=src          # tests + cobertura
```

Rutas configurables por variables de entorno: `RAW_DATA_PATH`, `OUTPUT_DB_PATH`.

## Modelo de datos (SCD2)

`movimientos_historicos` guarda una **versión por cambio** de cada transacción:

| Columna | Rol |
|---|---|
| `tx_id` | Identidad sintética (llave natural + `dup_seq`) |
| `row_hash` | Hash-diff de atributos variables (detección de correcciones) |
| `valid_from` / `valid_to` | Vigencia de la versión |
| `is_active` | Versión vigente |
| `change_type` | Evento que la creó: `nuevo` \| `corregido` |
| `closed_reason` | Motivo de cierre: `NULL` \| `corregido` \| `eliminado` |

Consultas típicas:

```sql
-- Estado vigente
SELECT * FROM movimientos_historicos WHERE is_active;

-- Qué se eliminó en el corte T1
SELECT * FROM movimientos_historicos
WHERE closed_reason = 'eliminado' AND valid_to = 'T1';
```

## Calidad de datos — resumen

| Inconsistencia | Decisión |
|---|---|
| **No existe `id` de transacción** (el glosario lo lista; solo hay `id_cliente`) | Identidad sintética = llave natural + ordinal `dup_seq` |
| Llave natural **no única** (0 duplicados reales; son transacciones distintas) | `dup_seq` las preserva sin perder ni fabricar filas |
| "Encoding roto" (`Inversi�n`) | **Falso positivo**: la data es UTF-8 válida; el `�` era la consola de Windows |
| `type` (10 variantes) y `fund` (23 variantes) | Normalización vía tablas de referencia |
| Nulos en `amount` / texto | `amount`→`NULL` (con `COALESCE` en el hash); texto→`Sin Especificar` |

El detalle completo del razonamiento está en **[docs/DECISIONS.md](docs/DECISIONS.md)**.

## Resultados sobre los datos entregados

Tras procesar T (50.000 filas) y T1 (49.000 filas):

- **49.000** registros activos (= universo de T1, **sin pérdida de datos**).
- Evolución del corte T1: **9.992** nuevos · **3.885** corregidos ·
  **10.992** eliminados · **35.123** sin cambios.
- Reconciliación: 10.992 + 3.885 + 35.123 = 50.000 (todas las filas de T
  quedan trazadas).
