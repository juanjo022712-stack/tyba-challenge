# Decisiones de Diseño y Calidad de Datos

Este documento explica **qué inconsistencias encontré, cómo decidí manejarlas y
por qué**. El enunciado dice explícitamente que no hay una respuesta única
correcta y que se evalúa el criterio y la justificación — así que aquí está el
razonamiento detrás de cada decisión.

---

## 1. El problema central: no existe un `id` de transacción

El glosario del enunciado define un campo:

> **id** — Identificador de la transacción

Pero **ese campo no existe en los datos**. Las columnas reales son:

```
id_cliente, date, product, type, fund, amount, description, commercial_name
```

Existe `id_cliente` (que se repite entre filas), pero **no** un identificador
único por transacción. Toda la lógica de evolución del enunciado (nuevo /
corregido / eliminado / sin cambios) está definida "por `id`", así que **sin ese
`id` hay que reconstruir una identidad**. Esta es la decisión más importante del
ejercicio.

### 1.1. Estrategia de identidad: llave natural + ordinal

Reconstruyo una **llave natural** con los atributos que definen "el mismo
movimiento", y calculo un `tx_id` = `SHA256` de esa llave:

```
tx_id = sha256( id_cliente | date | product | type | fund | dup_seq )
```

**¿Por qué se excluyen `amount` y `description` de la identidad?**
Porque el enunciado define una corrección como *"un id que aparece con distinto
amount, description u otro campo"*. Es decir, `amount` y `description` son
**atributos variables que pueden corregirse**; si formaran parte de la
identidad, una corrección de monto se vería como "una transacción distinta" en
lugar de una corrección. Por eso van fuera de la llave y dentro del `row_hash`
(ver §2).

> Nota: este es el criterio **opuesto** al de la lambda `ultron/nnm` de
> tyba-backend, que sí incluye `valor` en su identidad — porque su caso de uso
> no tiene semántica de "corrección" (hace upsert por contenido completo).
> La elección depende del contrato: aquí el contrato pide detectar correcciones.

### 1.2. El `dup_seq`: la llave natural NO es única

Al analizar los datos descubrí que `(id_cliente, date, product, type, fund)`
**no es único**:

| | T | T1 |
|---|---|---|
| Grupos con >1 fila | 100 | 97 |
| Duplicados EXACTOS (todas las columnas iguales) | **0** | **0** |
| Difieren en `amount` (transacciones distintas) | 95 | 93 |
| Difieren solo en `description`/otro | 5 | 4 |

**Hallazgo clave: no hay ni un solo duplicado real.** Cada colisión son dos
transacciones genuinamente distintas. Ejemplo real:

```
CLI000023 · 2024-10-06 · Fondo de Pensión · salida · Crecimiento
  → "Ajuste por valoración"  $14.011.467,22
  → "Traslado entre fondos"  $27.027.036,62
```

Esto descarta dos enfoques ingenuos:
- `drop_duplicates(keep='first')` **no borra duplicados: borra transacciones
  reales** (perdería ~100 filas, cientos de millones en `amount`).
- Sumar/agregar por la llave **fabricaría** movimientos que nunca existieron
  (fusionaría el ajuste de 14M y el traslado de 27M en uno de 41M).

**Solución adoptada:** un ordinal determinista por grupo, que preserva cada
fila como registro propio:

```sql
dup_seq = row_number() OVER (
    PARTITION BY id_cliente, date, product, type, fund
    ORDER BY amount NULLS LAST, description, commercial_name
)
```

**Límite honesto (documentado):** el `ORDER BY` usa campos que *pueden*
corregirse, así que no es un emparejamiento semánticamente estable — es solo un
desempate **reproducible** (misma entrada → mismo `dup_seq`, necesario para la
idempotencia). Consecuencia: para el ~0.2% de filas en grupos colisionados, una
corrección puede registrarse como *eliminado + nuevo* en vez de *corregido*.
Para el 99.8% restante, las correcciones se detectan perfectamente. No existe
solución perfecta sin un `id` de transacción real; la alternativa "correcta"
(emparejar por mínimo delta de monto, tipo asignación) es sobre-ingeniería para
el 0.2% y queda como *future work*.

---

## 2. Detección de cambios: `row_hash` (hash-diff)

Para no comparar columna por columna, calculo un hash de los **atributos
variables**:

```
row_hash = sha256( coalesce(amount,'<NULL>') | description | commercial_name )
```

Dos detalles que importan:

1. **Separador `|` (`concat_ws`)**: concatenar sin separador produce colisiones
   (`'a'||'bc'` == `'ab'||'c'`). Con separador se evita.
2. **`COALESCE` sobre `amount`**: en SQL, `NULL || 'x' = NULL`. Como `amount`
   tiene ~1.500 nulos, sin `COALESCE` el `row_hash` sería `NULL` para esas filas
   y — peor — la comparación `NULL != NULL` nunca dispararía la corrección.
   Se reemplaza el NULL por un token estable. Además la comparación usa
   `IS DISTINCT FROM`, que trata NULL de forma segura.

---

## 3. SCD Tipo 2: esquema y semántica

Cada fila de `movimientos_historicos` es **una versión** de un `tx_id`:

| Columna | Significado |
|---|---|
| `valid_from` | corte en que la versión pasó a activa |
| `valid_to` | corte en que se cerró (`NULL` si vigente) |
| `is_active` | `TRUE` = versión vigente |
| `change_type` | evento que **creó** la versión: `nuevo` \| `corregido` |
| `closed_reason` | por qué se **cerró**: `NULL` \| `corregido` \| `eliminado` |

Flujo por corte:
- **Nuevo**: `tx_id` nunca visto → se inserta versión activa `change_type='nuevo'`.
- **Corregido**: `tx_id` presente con `row_hash` distinto → se cierra la versión
  vieja (`closed_reason='corregido'`, `is_active=FALSE`) y se inserta la nueva
  (`change_type='corregido'`, activa).
- **Eliminado**: `tx_id` ya no aparece → se cierra la versión
  (`closed_reason='eliminado'`, `is_active=FALSE`) y **no se inserta versión
  nueva** → un eliminado **no queda activo**.
- **Sin cambios**: `tx_id` con mismo `row_hash` → no se toca (sigue activo con su
  `valid_from` original).

**Por qué este diseño:** separa el "estado de nacimiento" (`change_type`) del
"motivo de cierre" (`closed_reason`), de modo que la historia es auto-explicativa
y consultable ("¿qué se eliminó en el corte T1?" = `closed_reason='eliminado'
AND valid_to='T1'`), sin necesidad de que cada query recuerde filtros especiales.

---

## 4. Calidad de datos

### 4.1. Encoding — era un falso positivo

Inicialmente parecía haber corrupción de caracteres (`Fondo de Inversi�n`).
**Al inspeccionar los bytes, la data es UTF-8 válida**: el codepoint es
`U+00F3` = `ó`, el string ya es exactamente `"Fondo de Inversión"`. El `�` era
un artefacto de **renderizado de la consola de Windows** (cp1252), no del dato.
Verificado: **0** ocurrencias de `U+FFFD` y **0** de doble-encoding (`Ã`, `Â`)
en todas las columnas.

> Se eliminó la función `clean_text` heredada: además de no aplicar (sus mapeos
> no coincidían con el dato real), **corrompía** valores correctos por
> reemplazo de substrings: `'Fiduciaria Bogotá' → 'Fiduciaria Bogotáá'`,
> `'Itaú' → 'Itaúú'`. La lección: verificar la corrupción a nivel de bytes antes
> de "arreglarla". El pipeline lee/escribe siempre con UTF-8 explícito.

### 4.2. Normalización de categóricos (`type`, `fund`)

`type` llegaba en 10 variantes (`IN`, `in`, `ENTRADA`, `Entrada`, ...) y `fund`
en 23 (mayúsculas + espacios dobles). Son **vocabularios cerrados**, así que se
normalizan con **tablas de referencia** (`ref_type`, `ref_fund`) — el mapeo vive
como *datos*, no como código: agregar un caso es una fila, no un `if`. Los
valores no vistos hacen *fallback* a su forma normalizada (nunca se pierden en
silencio). Resultado: `type ∈ {entrada, salida}`, `fund ∈ {7 valores canónicos}`.

### 4.3. Nulos

- `amount`: se conserva `NULL` (no se inventa un 0 que falsearía los montos);
  se maneja con `COALESCE` solo dentro del `row_hash` (§2).
- `description`, `commercial_name`: `NULL`/vacío → `'Sin Especificar'`.

---

## 5. Escala e idempotencia

El enunciado insiste en escala ("millones de filas"). Decisiones:

- **Lectura nativa en DuckDB** (`read_parquet`) y **limpieza en SQL** (set-based),
  en vez de cargar todo a Pandas en memoria. Evita el anti-patrón que el propio
  enunciado advierte.
- **Idempotencia**: cada corte se registra en `cortes_procesados`; reprocesarlo
  es un no-op. `docker compose up` repetido no corrompe la historia. (Para
  reconstruir desde cero se borra el archivo `.duckdb`.)
- **SQL parametrizado** (`?`) en lugar de f-strings (evita inyección y es
  buena práctica).

### 5.1. Qué haría distinto en producción (AWS/GCP, GB+ reales)

- **Deletes acotados a la partición**: hoy el "eliminado" compara toda la
  historia activa contra el corte completo — correcto cuando cada corte es el
  estado total, como en este reto. Con cortes por ventana, acotaría la
  reconciliación a la partición (mes/día), como hace `ultron/nnm._reconcile_months`.
- **MERGE / upsert idempotente** sobre almacén columnar particionado (BigQuery,
  Snowflake, Redshift, o Iceberg/Athena) en vez de un archivo DuckDB mutable de
  un solo nodo.
- **Contrato de datos** (validación tipo Pydantic / Great Expectations / dbt
  tests) que falle la carga ante violaciones de esquema, + observabilidad por
  corrida (conteos in/out, % de nulos, drift de montos).
- **Orquestación** (Airflow / Step Functions / Cloud Composer) con reintentos,
  alertas y *dead-letter* para filas inválidas.

---

## 6. Resumen de correcciones sobre la versión inicial

| # | Problema original | Estado |
|---|---|---|
| 1 | `drop_duplicates` borraba ~100 transacciones reales | Preservadas vía `dup_seq` |
| 2 | `row_hash` NULL cuando `amount` es NULL | `COALESCE` + `IS DISTINCT FROM` |
| 3 | Hash sin separador → colisiones | `concat_ws('|', ...)` |
| 4 | "eliminado" quedaba `is_active=TRUE` | Cerrado correctamente, no activo |
| 5 | `record_status` no se actualizaba al cerrar | `change_type` + `closed_reason` |
| 6 | Analítica contaba eliminados como activos | Eliminados no activos; sin hacks |
| 7 | `tabulate` faltaba en requirements (crash en Docker) | Agregado |
| 8 | `clean_text` corrompía datos correctos | Eliminado (data ya era UTF-8) |
| 9 | Rutas absolutas de Windows hardcodeadas | Rutas portables (relativas al repo) |
| 10 | SQL armado con f-strings | Parametrizado con `?` |
| 11 | Rama SCD2 sin tests | Cobertura completa (97%) |
| 12 | CI sin lint ni cobertura | ruff + pytest-cov + matriz de Python |
