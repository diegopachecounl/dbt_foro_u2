{% macro clasificacion_aire(col) %}
    CASE
        WHEN {{ col }} <= 50 THEN 'Bueno'
        WHEN {{ col }} > 50 AND {{ col }} <= 100 THEN 'Moderado'
        ELSE 'Dañino'
    END
{% endmacro %}
