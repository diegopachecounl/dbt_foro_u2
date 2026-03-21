{{ config(materialized='table') }}
WITH clima AS (
    SELECT * FROM {{ ref('stg_clima') }}
),
aire AS (
    SELECT * FROM {{ ref('stg_calidad_aire') }}
)

SELECT 
    c.nombre_ciudad,
    c.temp_celsius,
    c.condicion_climatica,
    a.indice_ica,
    a.particulas_pm25,
    {{ clasificacion_aire('a.indice_ica') }} AS categoria_calidad_aire
FROM clima c
JOIN aire a
    ON c.nombre_ciudad = a.nombre_ciudad
