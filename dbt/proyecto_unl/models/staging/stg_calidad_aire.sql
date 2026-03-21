WITH source AS (
    SELECT * FROM {{ source('raw_data', 'calidad_aire') }}
)
SELECT ciudad_id AS nombre_ciudad, indice_ica, particulas_pm25 FROM source
